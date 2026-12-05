"""Workflow-local conversations reconstructed by deterministic activity replay."""

from collections.abc import Awaitable, Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from itertools import count
import asyncio
import hashlib
import json
import typing
from typing import Optional
from uuid import uuid4

import connect
import pydantic

from vectorops.runner.api import composition as c
from vectorops.runner.api import inbox as inbox_api
from vectorops.runner.api.llm import models, provider, tools as tool_api
from vectorops.runner.api.llm import compaction_context, invocation, observability
from vectorops.runner.api.llm import choice as choice_api
from vectorops.runner.api.llm import compaction as compaction_api
from vectorops.runner.api.llm.configuration import (
    explicit_options,
    resolve_configuration,
)
from vectorops.runner.runner.activity_context import ActivityExecutionContext
from vectorops.runner.runner.errors import ActivityError, ReplayMismatchError
from vectorops.runner.runner import streaming


def _encoded(value: pydantic.JsonValue) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _digest(value: pydantic.JsonValue) -> str:
    return hashlib.sha256(_encoded(value).encode()).hexdigest()


class LLM:
    def __init__(
        self,
        identity: str,
        settings: Optional[
            typing.Union[models.Settings, models.SettingsOverrides]
        ] = None,
        *,
        profile: Optional[str] = None,
        system_prompt: Optional[str] = None,
        backend: Optional[provider.Provider] = None,
        compaction: typing.Union[
            models.Compaction, None, models.Unset
        ] = models.Unset.VALUE,
        default_compaction: Optional[models.Compaction] = None,
        retry: Optional[models.RetryPolicy] = None,
        raise_tool_errors: bool = False,
        inbox: Optional[inbox_api.Inbox] = None,
        agent_events: Optional[
            Callable[[], Awaitable[list[connect.UserMessage]]]
        ] = None,
        **overrides: typing.Unpack[models.SettingsParameters],
    ) -> None:
        context = c.workflow_context()
        if not identity.strip():
            raise ValueError("LLM identity must not be blank")
        self._context = context
        self._identity = identity
        self._session_id = uuid4().hex
        self._profile = profile
        self._default_compaction = (
            None
            if default_compaction is None
            else default_compaction.model_copy(deep=True)
        )
        self._overrides = explicit_options(settings, compaction=compaction, **overrides)
        if retry is not None:
            self._overrides["retry"] = retry.model_dump(mode="json", exclude_unset=True)
        self._retry = models.RetryPolicy()
        self._raise_tool_errors = raise_tool_errors
        self._settings: Optional[models.Settings] = None
        self._system_prompt = system_prompt
        self._backend = backend if backend is not None else provider.ConnectProvider()
        self._compaction: Optional[models.Compaction] = None
        self._messages: list[connect.Message] = []
        self._compaction_history = compaction_api.History()
        self._modern_compaction = context.workflow.compaction_version is not None
        self._image_compaction = context.workflow.compaction_version in (2, 3)
        self._usage = connect.Usage()
        self._busy = False
        self._inbox = inbox
        self._agent_events = agent_events

    def _check_context(self) -> None:
        if c.workflow_context() is not self._context:
            raise RuntimeError("LLM belongs to a different workflow context")

    @contextmanager
    def _mutation(self) -> Iterator[None]:
        self._check_context()
        if self._busy:
            raise RuntimeError(
                "overlapping mutations on the same LLM are not supported"
            )
        self._busy = True
        try:
            yield
        finally:
            self._busy = False

    @property
    def settings(self) -> models.Settings:
        self._check_context()
        if self._settings is None:
            raise RuntimeError(
                "LLM settings are resolved at the first generation; use await resolve_settings() to read them separately"
            )
        return self._settings.model_copy(deep=True)

    async def _configure(self) -> models.Configuration:
        resolved = await resolve_configuration(
            self._overrides,
            profile=self._profile,
            default_compaction=self._default_compaction,
        )
        self._settings = resolved.generation_settings()
        self._compaction = (
            None
            if resolved.compaction is None
            else resolved.compaction.for_execution(self._modern_compaction)
        )
        self._retry = resolved.retry
        return resolved

    @property
    def history(self) -> tuple[connect.Message, ...]:
        self._check_context()
        return tuple(message.model_copy(deep=True) for message in self._messages)

    @property
    def usage(self) -> connect.Usage:
        self._check_context()
        return self._usage.model_copy(deep=True)

    def set_system_prompt(self, prompt: Optional[str]) -> None:
        with self._mutation():
            self._system_prompt = prompt

    def set_settings(self, settings: models.SettingsOverrides) -> None:
        """Replace generation overrides without resetting history or runtime policies.

        Omitted fields inherit the selected profile and workspace LLM settings
        on the next round instead of retaining a previous explicit value.
        Profile selection, compaction, and retry overrides are unchanged.
        """
        with self._mutation():
            self._overrides = {
                **{
                    key: value
                    for key, value in self._overrides.items()
                    if key in ("compaction", "retry")
                },
                **explicit_options(settings),
            }

    def set_raise_tool_errors(self, enabled: bool) -> None:
        with self._mutation():
            self._raise_tool_errors = enabled

    def add_message(self, message: connect.Message) -> None:
        with self._mutation():
            self._messages.append(message.model_copy(deep=True))

    def add_user_message(self, text: str) -> None:
        self.add_message(connect.UserMessage(content=text))

    def _request(
        self, definitions: Sequence[connect.ToolSpec], *, snapshot: bool = False
    ) -> connect.GenerateRequest:
        """Snapshot list membership; retry isolates messages at the provider boundary."""
        assert self._settings is not None
        messages = list(self._messages)
        factory = (
            connect.GenerateRequest.model_construct
            if snapshot
            else connect.GenerateRequest
        )
        request = factory(
            messages=messages,
            system_prompt=self._system_prompt,
            tools=list(definitions),
            temperature=self._settings.temperature,
            max_output_tokens=self._settings.max_output_tokens,
            reasoning=self._settings.reasoning,
        )
        return (
            request.model_copy(update={"messages": messages}) if snapshot else request
        )

    def _input(
        self,
        request: connect.GenerateRequest,
        settings: Optional[models.Settings] = None,
    ) -> dict[str, pydantic.JsonValue]:
        assert self._settings is not None
        selected = self._settings if settings is None else settings
        payload = selected.model_dump(mode="json")
        if selected.credential_profile is None:
            payload.pop("credential_profile", None)
        return {
            "instance": self._identity,
            "request_digest": _digest(
                {
                    "request": request.model_dump(mode="json"),
                    "settings": payload,
                }
            ),
        }

    async def _invoke(
        self,
        call: c.ActivityCall,
        request: typing.Union[
            connect.GenerateRequest, Callable[[], connect.GenerateRequest]
        ],
        *,
        settings: Optional[models.Settings] = None,
        finalize: Optional[invocation.Finalizer] = None,
        metadata: Optional[Callable[[], pydantic.JsonValue]] = None,
    ) -> pydantic.JsonValue:
        """Prepare requests once for live work, never for terminal generation replay."""
        assert self._settings is not None
        selected = self._settings if settings is None else settings
        prepared: Optional[connect.GenerateRequest] = None

        def prepare() -> connect.GenerateRequest:
            nonlocal prepared
            if prepared is None:
                prepared = request() if callable(request) else request
            return prepared

        def provider_request() -> connect.GenerateRequest:
            return prepare().model_copy(
                update={"session": connect.SessionHints(session_id=self._session_id)}
            )

        def operation_input() -> dict[str, pydantic.JsonValue]:
            value = self._input(prepare(), selected)
            if metadata is not None:
                value["compaction"] = metadata()
            return value

        return await invocation.invoke(
            call,
            operation_input,
            self._backend,
            selected,
            provider_request,
            self._retry,
            finalize,
        )

    def _account(self, response: connect.AssistantMessage) -> None:
        self._usage = connect.accumulate_usage(self._usage, response.usage)

    @c.activity_wrapper(kind="llm.generate", version=1)
    async def _generate(
        self, call: c.ActivityCall, definitions: Sequence[connect.ToolSpec]
    ) -> connect.AssistantMessage:
        response = connect.AssistantMessage.model_validate(
            await self._invoke(call, lambda: self._request(definitions))
        )
        self._messages.append(response.model_copy(deep=True))
        self._account(response)
        return response

    def _signature(self, definitions: Sequence[connect.ToolSpec]) -> str:
        if self._modern_compaction:
            return ""
        assert self._settings is not None
        return _digest(
            {
                "model": self._settings.model,
                "system_prompt": self._system_prompt,
                "tools": [
                    definition.model_dump(mode="json") for definition in definitions
                ],
                "reasoning": (
                    None
                    if self._settings.reasoning is None
                    else self._settings.reasoning.model_dump(mode="json")
                ),
            }
        )

    @c.activity_wrapper(kind="llm.generate", name="_generate", version=2)
    async def _generate_measured(
        self, call: c.ActivityCall, definitions: Sequence[connect.ToolSpec]
    ) -> connect.AssistantMessage:
        def measured(
            item: streaming.ActivityFinal[pydantic.JsonValue],
            ctx: ActivityExecutionContext,
        ) -> streaming.ActivityFinal[pydantic.JsonValue]:
            assert self._settings is not None and self._compaction is not None
            result = models.Generation(
                response=connect.AssistantMessage.model_validate(item.value),
                message_id=ctx.step_id,
                context_window=compaction_api.context_window(
                    self._settings, self._compaction
                ),
            )
            if self._modern_compaction:
                assert item.metrics is not None
                result.output_budget = observability.Metrics.model_validate(
                    item.metrics["llm"]
                ).output_budget
            return streaming.ActivityFinal(result.model_dump(mode="json"), item.metrics)

        generation = models.Generation.model_validate(
            await self._invoke(
                call, lambda: self._request(definitions), finalize=measured
            )
        )
        self._compaction_history.record(
            generation, len(self._messages), self._signature(definitions)
        )
        self._messages.append(generation.response.model_copy(deep=True))
        self._account(generation.response)
        return generation.response

    async def _round(
        self, definitions: Sequence[connect.ToolSpec]
    ) -> connect.AssistantMessage:
        """Recover one recorded overflow without repeating tools or predicting fit."""
        policy = self._compaction
        if policy is None or policy.max_context_characters is not None:
            await self._maybe_compact(definitions)
            return await self._generate(definitions)
        try:
            response = await self._generate_measured(definitions)
        except ActivityError as exc:
            anchor = self._compaction_history.latest_anchor()
            if exc.error.type != "ContextLengthError" or anchor is None:
                raise
            if not await self._compact_at(anchor, definitions, force=True):
                if self._modern_compaction:
                    raise models.CompactionCapacityError(
                        "Generation exceeded context capacity, but no measured prefix "
                        "satisfies recent-message, token, and complete-exchange retention."
                    ) from exc
                raise
            response = await self._generate_measured(definitions)
        anchor = self._compaction_history.latest_anchor(len(self._messages) - 1)
        if anchor is not None:
            await self._compact_at(anchor, definitions)
        return response

    async def generate(
        self, *, tools: Sequence[connect.ToolSpec] = ()
    ) -> connect.AssistantMessage:
        with self._mutation():
            await self._configure()
            await self._steer()
            return await self._round(tools)

    async def _steer(self) -> bool:
        messages = () if self._inbox is None else await self._inbox.drain()
        self._messages.extend(message.to_message() for message in messages)
        events = [] if self._agent_events is None else await self._agent_events()
        self._messages.extend(events)
        return bool(messages or events)

    async def run(
        self,
        *,
        tools: Sequence[tool_api.ToolBinding] = (),
        tool_set: Optional[tool_api.ToolSet] = None,
        max_rounds: Optional[int] = None,
    ) -> connect.AssistantMessage:
        """Run parallel tool rounds, committing results in model-call order.

        Tool exceptions become model-visible responses by default. Strict mode
        and runner infrastructure failures propagate after all calls settle,
        without appending a partial round.
        Optional immutable tool sets advance after complete rounds, including
        replayed results, and expose new bindings only to the following round.
        """
        result = await self._run(tools=tools, tool_set=tool_set, max_rounds=max_rounds)
        assert isinstance(result, connect.AssistantMessage)
        return result

    async def run_with_choice(
        self,
        choices: Mapping[str, str],
        *,
        tools: Sequence[tool_api.ToolBinding] = (),
        tool_set: Optional[tool_api.ToolSet] = None,
        max_rounds: Optional[int] = None,
        max_retries: int = 2,
    ) -> choice_api.ChoiceResult:
        """Run a durable choice loop on this conversation, without a child workflow.

        The choice tool records an outcome without ending the ordinary tool loop.
        A final assistant message supplies the answer. Repairs share the round
        budget, and protocol exchanges remain in history for deterministic replay.
        """
        completion = choice_api.Completion(choices, max_retries)
        result = await self._run(
            tools=tools, tool_set=tool_set, max_rounds=max_rounds, completion=completion
        )
        assert isinstance(result, choice_api.ChoiceResult)
        return result

    @contextmanager
    def _choice_scope(
        self, completion: Optional[choice_api.Completion]
    ) -> Iterator[None]:
        prompt = self._system_prompt
        if completion is not None:
            self._system_prompt = "\n\n".join(
                part for part in (prompt, completion.instruction()) if part
            )
        try:
            yield
        finally:
            self._system_prompt = prompt

    async def _run(
        self,
        *,
        tools: Sequence[tool_api.ToolBinding],
        tool_set: Optional[tool_api.ToolSet],
        max_rounds: Optional[int],
        completion: Optional[choice_api.Completion] = None,
    ) -> typing.Union[connect.AssistantMessage, choice_api.ChoiceResult]:
        if max_rounds is not None and (
            isinstance(max_rounds, bool)
            or not isinstance(max_rounds, int)
            or max_rounds < 1
        ):
            raise ValueError("max_rounds must be positive")
        static = tuple(tools)
        selected = tool_set

        def resolve(
            current: Optional[tool_api.ToolSet],
        ) -> tuple[dict[str, tool_api.ToolBinding], list[connect.ToolSpec]]:
            available = [*static, *(current.bindings if current is not None else ())]
            bindings = {tool.definition.name: tool for tool in available}
            if len(bindings) != len(available):
                raise ValueError("duplicate tool names")
            return bindings, [tool.definition for tool in available]

        bindings, definitions = resolve(selected)
        if completion is not None:
            completion.definitions(definitions)

        async def invoke(request: connect.ToolCallBlock) -> connect.ToolResultMessage:
            if completion is not None and completion.handles(request):
                return completion.select(request)
            return await tool_api.invoke_tool(
                bindings.get(request.name),
                request,
                instance=self._identity,
                raise_errors=self._raise_tool_errors,
            )

        with self._mutation(), self._choice_scope(completion):
            resolved = await self._configure()
            limit = resolved.max_rounds if max_rounds is None else max_rounds
            for index in count():
                if limit is not None and index >= limit:
                    break
                if index:
                    await self._configure()
                await self._steer()
                response = await self._round(
                    definitions
                    if completion is None
                    else completion.definitions(definitions)
                )
                calls = [
                    block for block in response.content if block.type == "tool_call"
                ]
                if not calls:
                    if (limit is None or index + 1 < limit) and await self._steer():
                        continue
                    if completion is not None:
                        try:
                            return completion.accept(response)
                        except ValueError as exc:
                            self._messages.append(completion.repair(str(exc)))
                            continue
                    return response
                results = await asyncio.gather(
                    *(invoke(request) for request in calls),
                    return_exceptions=True,
                )
                for result in results:
                    if isinstance(result, BaseException):
                        raise result
                completed = [
                    result
                    for result in results
                    if isinstance(result, connect.ToolResultMessage)
                ]
                work_results = [
                    result
                    for request, result in zip(calls, completed)
                    if completion is None or not completion.handles(request)
                ]
                if selected is not None and work_results:
                    next_set = selected.advance(
                        tuple(result.model_copy(deep=True) for result in work_results)
                    )
                    bindings, definitions = resolve(next_set)
                    selected = next_set
                self._messages.extend(completed)
                if completion is not None and any(
                    completion.handles(request) and result.is_error
                    for request, result in zip(calls, completed)
                ):
                    self._messages.append(
                        completion.repair("Invalid choice arguments.")
                    )
        raise models.RoundLimitError(f"LLM exceeded max_rounds={limit}")

    async def _maybe_compact(self, definitions: Sequence[connect.ToolSpec]) -> None:
        """Compact an old prefix without splitting assistant/tool exchanges."""
        policy = self._compaction
        if policy is None or policy.max_context_characters is None:
            return
        operation = await self._context.replay_operation()
        if operation is None:
            cut = compaction_api.legacy_cut(self._messages, policy)
        else:
            recorded = compaction_api.recorded_compaction(operation, self._identity)
            if recorded is None:
                return
            cut = recorded.cut
            if cut is None:
                cut = compaction_api.legacy_cut(self._messages, policy)
        if cut is not None:
            await self._compact(cut, policy.instruction, definitions)

    @c.activity_wrapper(kind="llm.compact", version=1)
    async def _compact(
        self,
        call: c.ActivityCall,
        cut: int,
        instruction: str,
        definitions: Sequence[connect.ToolSpec],
    ) -> None:
        assert self._settings is not None
        summary = compaction_api.legacy_summary(
            self._messages,
            cut,
            instruction,
            self._settings,
            self._request(definitions),
        )
        response = connect.AssistantMessage.model_validate(
            await self._invoke(
                call,
                summary.request,
                finalize=summary.finalize,
                metadata=lambda: {"cut": cut},
            )
        )
        text = compaction_api.summary_text(response)
        self._messages = compaction_api.replacement(self._messages, cut, text)
        self._account(response)

    async def _compact_at(
        self,
        message_id: str,
        definitions: Sequence[connect.ToolSpec],
        *,
        force: bool = False,
    ) -> bool:
        assert self._compaction is not None
        operation = await self._context.replay_operation()
        recorded = (
            None
            if operation is None
            else compaction_api.recorded_compaction(operation, self._identity)
        )
        if operation is not None and recorded is None:
            return False
        selection = None if recorded is None else recorded.selection
        if selection is None:
            selection = self._compaction_history.select(
                self._messages,
                message_id,
                self._compaction,
                self._signature(definitions),
                force=force,
                modern=self._modern_compaction,
                allow_images=self._image_compaction,
                legacy=recorded is not None,
            )
        if selection is None:
            return False
        if selection.anchor_id != message_id:
            raise ReplayMismatchError("recorded compaction anchor differs from history")
        self._compaction_history.validate(selection, self._messages)
        if self._modern_compaction:
            await self._compact_context(
                selection,
                definitions,
                force=force,
                provider_tokens=recorded is None or recorded.provider_tokens,
            )
        else:
            await self._compact_measured(selection, definitions)
        return True

    @c.activity_wrapper(kind="llm.compact", name="_compact", version=3)
    async def _compact_context(
        self,
        call: c.ActivityCall,
        selection: compaction_api.Selection,
        definitions: Sequence[connect.ToolSpec],
        *,
        force: bool = False,
        provider_tokens: bool = True,
    ) -> None:
        """Summarize one readable prefix, then atomically replace it on success."""
        assert self._settings is not None and self._compaction is not None
        settings = compaction_context.settings(self._settings, self._compaction)
        prepared: Optional[compaction_context.Summary] = None

        def prepare() -> compaction_context.Summary:
            nonlocal prepared
            if prepared is None:
                assert self._settings is not None and self._compaction is not None
                prepared = compaction_context.prepare(
                    self._request(definitions, snapshot=True),
                    selection.cut,
                    self._compaction,
                    self._settings,
                    self._compaction_history.has_summary,
                    prefix_tokens=(
                        selection.prefix_tokens if provider_tokens else None
                    ),
                )
            return prepared

        response = connect.AssistantMessage.model_validate(
            await self._invoke(
                call,
                lambda: prepare().request,
                settings=settings,
                finalize=lambda item, ctx: prepare().finalize(item, ctx),
                metadata=lambda: {
                    "anchor_id": selection.anchor_id,
                    "trigger": "overflow" if force else "threshold",
                    "measured_prefix_tokens": selection.prefix_tokens,
                    "selection": selection.model_dump(mode="json"),
                    **prepare().metadata.model_dump(mode="json"),
                },
            )
        )
        text = compaction_api.summary_text(response)
        self._messages = compaction_context.replacement(
            self._messages, selection.cut, text
        )
        self._compaction_history.commit(selection, None)
        self._account(response)

    @c.activity_wrapper(kind="llm.compact", name="_compact", version=2)
    async def _compact_measured(
        self,
        call: c.ActivityCall,
        selection: compaction_api.Selection,
        definitions: Sequence[connect.ToolSpec],
    ) -> None:
        """Record one summary update, then atomically replace only its selected prefix."""
        assert self._settings is not None and self._compaction is not None
        summary = self._compaction_history.prepare(
            self._messages,
            selection,
            self._compaction,
            self._settings,
            self._request(definitions, snapshot=True),
        )
        response = connect.AssistantMessage.model_validate(
            await self._invoke(
                call,
                summary.request,
                settings=summary.settings,
                finalize=summary.finalize,
                metadata=lambda: {"selection": selection.model_dump(mode="json")},
            )
        )
        text = compaction_api.summary_text(response)
        summary_tokens = compaction_api.summary_tokens(
            response, summary.settings, self._settings
        )
        self._compaction_history.commit(selection, summary_tokens)
        self._messages = compaction_api.replacement(self._messages, selection.cut, text)
        self._account(response)
