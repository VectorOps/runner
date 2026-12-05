"""Local async activities routed through the active workflow session."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import aclosing
from contextvars import ContextVar
from copy import deepcopy
from dataclasses import dataclass, field
from functools import wraps
import inspect
from pathlib import Path
import typing

import pydantic

from vectorops.runner import input_schema, models, presentation as presentation_models
from vectorops.runner.api import definitions
from vectorops.runner.runner.activity_context import ActivityExecutionContext
from vectorops.runner.runner.context import (
    ActivityReconstruction,
    WorkflowExecutionContext,
)
from vectorops.runner.runner.errors import ActivityError
from vectorops.runner.runner import streaming
from vectorops.runner.runner import context as context_models

P = typing.ParamSpec("P")
T = typing.TypeVar("T", bound=pydantic.JsonValue)
R = typing.TypeVar("R")
_CURRENT_CONTEXT: ContextVar[typing.Optional[WorkflowExecutionContext]] = ContextVar(
    "workflow_context", default=None
)


def workflow_context() -> WorkflowExecutionContext:
    """Return the active workflow context, rejecting calls from activity code."""
    context = _CURRENT_CONTEXT.get()
    if context is None:
        raise RuntimeError("operation requires an active workflow context")
    return context


async def run_recorded_invocation(
    operation: models.StepOperation,
    invoke: Callable[
        [ActivityExecutionContext, models.WorkflowStep], Awaitable[pydantic.JsonValue]
    ],
    *,
    replay_when: typing.Optional[Callable[[models.WorkflowStep], bool]] = None,
) -> pydantic.JsonValue:
    """Reconstruct orchestration inside one recorded invocation in its workflow context."""
    context = workflow_context()

    async def reconstruct(
        activity_context: ActivityExecutionContext, step: models.WorkflowStep
    ) -> pydantic.JsonValue:
        token = _CURRENT_CONTEXT.set(context)
        try:
            return await invoke(activity_context, step)
        finally:
            _CURRENT_CONTEXT.reset(token)

    return await context.run_activity(
        operation, ActivityReconstruction(reconstruct, replay_when)
    )


@dataclass(frozen=True)
class ActivityDefinition(typing.Generic[P, T]):
    func: Callable[typing.Concatenate[ActivityExecutionContext, P], Awaitable[T]]
    name: str
    kind: str = "activity"
    version: int = 1

    async def __call__(self, *args: P.args, **kwargs: P.kwargs) -> T:
        context = _CURRENT_CONTEXT.get()
        if context is None:
            raise RuntimeError("activities require an active workflow context")
        bound = inspect.signature(self.func).bind(None, *args, **kwargs)
        bound.apply_defaults()
        arguments = dict(bound.arguments)
        arguments.pop(next(iter(arguments)))
        operation = models.StepOperation(
            kind=self.kind, name=self.name, input=arguments, version=self.version
        )

        async def invoke(ctx: ActivityExecutionContext) -> pydantic.JsonValue:
            token = _CURRENT_CONTEXT.set(None)
            try:
                return await self.func(ctx, *args, **kwargs)
            finally:
                _CURRENT_CONTEXT.reset(token)

        return typing.cast(T, await context.run_activity(operation, invoke))


def activity(
    *,
    name: typing.Optional[str] = None,
    kind: typing.Optional[str] = None,
    namespace: typing.Optional[str] = None,
    version: int = 1,
) -> Callable[
    [Callable[typing.Concatenate[ActivityExecutionContext, P], Awaitable[T]]],
    ActivityDefinition[P, T],
]:
    def decorate(
        func: Callable[typing.Concatenate[ActivityExecutionContext, P], Awaitable[T]],
    ) -> ActivityDefinition[P, T]:
        if not inspect.iscoroutinefunction(func):
            raise TypeError("activity implementations must be async functions")
        _validate_context_parameter(func)
        operation = models.StepOperation(
            kind=_contract_kind(func, kind, namespace, "activity"),
            name=name or func.__name__,
            version=version,
        )
        return ActivityDefinition(
            func, operation.name, operation.kind, operation.version
        )

    return decorate


ActivityDelta = streaming.ActivityDelta
ActivityFinal = streaming.ActivityFinal


def delta(value: pydantic.JsonValue) -> ActivityDelta:
    return ActivityDelta(value)


def final(value: T) -> ActivityFinal[T]:
    return ActivityFinal(value)


@dataclass(frozen=True)
class StreamableActivityDefinition(typing.Generic[P, T]):
    func: Callable[
        typing.Concatenate[ActivityExecutionContext, P],
        AsyncGenerator[typing.Union[ActivityDelta, ActivityFinal[T]], None],
    ]
    name: str
    kind: str = "activity"
    version: int = 1

    async def __call__(self, *args: P.args, **kwargs: P.kwargs) -> T:
        context = _CURRENT_CONTEXT.get()
        if context is None:
            raise RuntimeError("activities require an active workflow context")
        bound = inspect.signature(self.func).bind(None, *args, **kwargs)
        bound.apply_defaults()
        arguments = dict(bound.arguments)
        arguments.pop(next(iter(arguments)))
        operation = models.StepOperation(
            kind=self.kind, name=self.name, input=arguments, version=self.version
        )

        async def invoke(
            ctx: ActivityExecutionContext,
        ) -> AsyncGenerator[streaming.StreamItem, None]:
            token = _CURRENT_CONTEXT.set(None)
            try:
                async with aclosing(self.func(ctx, *args, **kwargs)) as stream:
                    async for item in stream:
                        yield typing.cast(streaming.StreamItem, item)
            finally:
                _CURRENT_CONTEXT.reset(token)

        return typing.cast(T, await context.run_streaming_activity(operation, invoke))


def streamable_activity(
    *,
    name: typing.Optional[str] = None,
    kind: typing.Optional[str] = None,
    namespace: typing.Optional[str] = None,
    version: int = 1,
) -> Callable[
    [
        Callable[
            typing.Concatenate[ActivityExecutionContext, P],
            AsyncGenerator[typing.Union[ActivityDelta, ActivityFinal[T]], None],
        ]
    ],
    StreamableActivityDefinition[P, T],
]:
    def decorate(
        func: Callable[
            typing.Concatenate[ActivityExecutionContext, P],
            AsyncGenerator[typing.Union[ActivityDelta, ActivityFinal[T]], None],
        ],
    ) -> StreamableActivityDefinition[P, T]:
        if not inspect.isasyncgenfunction(func):
            raise TypeError("streamable activities must be async generator functions")
        _validate_context_parameter(func)
        operation = models.StepOperation(
            kind=_contract_kind(func, kind, namespace, "activity"),
            name=name or func.__name__,
            version=version,
        )
        return StreamableActivityDefinition(
            func, operation.name, operation.kind, operation.version
        )

    return decorate


def _module_name(func: Callable[..., object]) -> str:
    if not func.__module__.startswith("_runner_workflow_"):
        return func.__module__
    module_name = func.__globals__.get("__runner_contract_module__")
    if isinstance(module_name, str):
        return module_name
    source = inspect.getsourcefile(func)
    if source is None:
        raise ValueError("workflow source must be discoverable")
    return Path(source).stem


class ActivityCall:
    """One explicit recorded operation inside an always-executed wrapper."""

    def __init__(
        self, context: WorkflowExecutionContext, contract: models.StepOperation
    ) -> None:
        self._context = context
        self._contract = contract
        self._submitted = False
        self._closed = False

    def _operation(self, input: dict[str, pydantic.JsonValue]) -> models.StepOperation:
        if self._closed:
            raise RuntimeError("activity helper is no longer active")
        if _CURRENT_CONTEXT.get() is not self._context:
            raise RuntimeError("activity helper requires its workflow context")
        if self._submitted:
            raise RuntimeError("activity wrapper permits only one submission")
        operation = models.StepOperation(
            kind=self._contract.kind,
            name=self._contract.name,
            version=self._contract.version,
            input=input,
        )
        self._submitted = True
        return operation

    async def run(
        self,
        *,
        input: dict[str, pydantic.JsonValue],
        invoke: Callable[[ActivityExecutionContext], Awaitable[T]],
    ) -> T:
        operation = self._operation(input)

        async def isolated(ctx: ActivityExecutionContext) -> pydantic.JsonValue:
            token = _CURRENT_CONTEXT.set(None)
            try:
                return await invoke(ctx)
            finally:
                _CURRENT_CONTEXT.reset(token)

        return typing.cast(T, await self._context.run_activity(operation, isolated))

    async def stream(
        self,
        *,
        input: typing.Union[
            dict[str, pydantic.JsonValue], Callable[[], dict[str, pydantic.JsonValue]]
        ],
        invoke: Callable[
            [ActivityExecutionContext], AsyncGenerator[streaming.StreamItem, None]
        ],
    ) -> pydantic.JsonValue:
        """Defer informational input factories until a new activity is recorded."""
        operation = self._operation({} if callable(input) else input)

        async def isolated(
            ctx: ActivityExecutionContext,
        ) -> AsyncGenerator[streaming.StreamItem, None]:
            token = _CURRENT_CONTEXT.set(None)
            try:
                async with aclosing(invoke(ctx)) as items:
                    async for item in items:
                        yield item
            finally:
                _CURRENT_CONTEXT.reset(token)

        return await self._context.run_streaming_activity(
            operation, isolated, input_factory=input if callable(input) else None
        )


def activity_wrapper(
    *,
    name: typing.Optional[str] = None,
    kind: typing.Optional[str] = None,
    namespace: typing.Optional[str] = None,
    version: int = 1,
) -> Callable[[Callable[..., Awaitable[R]]], Callable[..., Awaitable[R]]]:
    """Inject an ActivityCall without recording or skipping the wrapper body.

    The helper is the first parameter of a free function, or follows ``self``
    in an instance method. Only explicit helper inputs and results are recorded.
    """

    def decorate(func: Callable[..., Awaitable[R]]) -> Callable[..., Awaitable[R]]:
        if not inspect.iscoroutinefunction(func):
            raise TypeError("activity wrappers must be async functions")
        parameters = list(inspect.signature(func).parameters.values())
        offset = int(bool(parameters) and parameters[0].name == "self")
        if len(parameters) <= offset or any(
            parameter.kind
            not in (
                inspect.Parameter.POSITIONAL_ONLY,
                inspect.Parameter.POSITIONAL_OR_KEYWORD,
            )
            for parameter in parameters[: offset + 1]
        ):
            raise TypeError("activity wrappers require a positional helper parameter")
        contract = models.StepOperation(
            kind=_contract_kind(func, kind, namespace, "activity"),
            name=name or func.__name__,
            version=version,
        )

        @wraps(func)
        async def wrapped(*args: object, **kwargs: object) -> R:
            context = _CURRENT_CONTEXT.get()
            if context is None:
                raise RuntimeError(
                    "activity wrappers require an active workflow context"
                )
            call = ActivityCall(context, contract)
            try:
                return await func(*args[:offset], call, *args[offset:], **kwargs)
            finally:
                call._closed = True

        return wrapped

    return decorate


def _contract_kind(
    func: Callable[..., object],
    kind: typing.Optional[str],
    namespace: typing.Optional[str],
    default: str,
) -> str:
    """Generate local contract names without using transient loader module IDs."""
    if kind is not None and namespace is not None:
        raise ValueError("kind and namespace are mutually exclusive")
    if kind is not None:
        if not kind.strip():
            raise ValueError("kind must not be empty")
        return kind
    if namespace is None:
        return default
    if not all(part.isidentifier() for part in namespace.split(".")):
        raise ValueError("namespace must contain dot-separated identifiers")
    if not func.__qualname__.isidentifier():
        raise ValueError(
            "generated kinds require a module-level callable or explicit kind"
        )
    return f"{namespace}.{_module_name(func)}.{func.__qualname__}"


def _validate_context_parameter(func: Callable[..., object]) -> None:
    parameters = list(inspect.signature(func).parameters.values())
    if not parameters or parameters[0].kind not in (
        inspect.Parameter.POSITIONAL_ONLY,
        inspect.Parameter.POSITIONAL_OR_KEYWORD,
    ):
        raise TypeError("activity implementations require a first context parameter")


@dataclass(frozen=True)
class WorkflowDefinition(typing.Generic[P, T]):
    func: Callable[typing.Concatenate[WorkflowExecutionContext, P], Awaitable[T]]
    name: str
    kind: str = "workflow"
    version: int = 1
    description: typing.Optional[str] = None
    hidden: bool = False
    presentation: presentation_models.WorkflowPresentation = field(
        default_factory=presentation_models.WorkflowPresentation
    )
    agent_task_schema: typing.Optional[dict[str, pydantic.JsonValue]] = None

    def describe(self, reference: str) -> definitions.WorkflowDescriptor:
        return definitions.WorkflowDescriptor(
            reference=reference,
            name=self.name,
            description=self.description,
            kind=self.kind,
            version=self.version,
            input_schema=definitions.input_model(self.func).model_json_schema(),
            agent_task_schema=self.agent_task_schema,
            presentation=self.presentation.model_copy(deep=True),
        )

    async def __call__(self, *args: P.args, **kwargs: P.kwargs) -> T:
        context = _CURRENT_CONTEXT.get()
        if context is None:
            raise RuntimeError("child workflows require an active workflow context")
        bound = inspect.signature(self.func).bind(None, *args, **kwargs)
        bound.apply_defaults()
        arguments = dict(bound.arguments)
        arguments.pop(next(iter(arguments)))
        configuration = models.Workflow(
            id="binding",
            definition_ref=self.name,
            input=arguments,
            kind=self.kind,
            version=self.version,
        )
        reference = context.project.resolver.reference_for(self.func)
        response = await context.submitter.submit(
            context_models.InvokeChildRequest(
                context_models.SpawnRequest(
                    reference=reference,
                    input=configuration.input,
                    contract_kind=self.kind,
                    version=self.version,
                    description=self.description,
                )
            )
        )
        if response.kind != "join":
            raise RuntimeError("executor returned an invalid child response")
        if response.error is not None:
            raise ActivityError(response.error)
        outcome = response.outcomes[0]
        if outcome.kind == "failed":
            raise ActivityError(outcome.error)
        if outcome.kind == "cancelled":
            raise asyncio.CancelledError(outcome.reason)
        return typing.cast(T, outcome.result)


def workflow(
    *,
    name: typing.Optional[str] = None,
    description: typing.Optional[str] = None,
    kind: typing.Optional[str] = None,
    namespace: typing.Optional[str] = None,
    version: int = 1,
    hidden: bool = False,
    presentation: typing.Optional[presentation_models.WorkflowPresentation] = None,
    agent_task_schema: typing.Optional[dict[str, pydantic.JsonValue]] = None,
) -> Callable[
    [Callable[typing.Concatenate[WorkflowExecutionContext, P], Awaitable[T]]],
    WorkflowDefinition[P, T],
]:
    def decorate(
        func: Callable[typing.Concatenate[WorkflowExecutionContext, P], Awaitable[T]],
    ) -> WorkflowDefinition[P, T]:
        if not inspect.iscoroutinefunction(func):
            raise TypeError("workflow implementations must be async functions")
        parameters = list(inspect.signature(func).parameters.values())
        if not parameters or parameters[0].kind not in (
            inspect.Parameter.POSITIONAL_ONLY,
            inspect.Parameter.POSITIONAL_OR_KEYWORD,
        ):
            raise TypeError(
                "workflow implementations require a first context parameter"
            )
        if not func.__qualname__.isidentifier():
            raise ValueError("persistent workflows must be module-level functions")
        if any(
            parameter.kind
            not in (
                inspect.Parameter.POSITIONAL_OR_KEYWORD,
                inspect.Parameter.KEYWORD_ONLY,
            )
            for parameter in parameters[1:]
        ):
            raise TypeError("workflow inputs must be named parameters")
        if name is not None and not name.strip():
            raise ValueError("workflow name must not be empty")
        module_name = _module_name(func)
        contract = models.Workflow(
            id="declaration",
            definition_ref="declaration",
            kind=_contract_kind(func, kind, namespace, "workflow"),
            version=version,
        )
        schema = deepcopy(agent_task_schema)
        if schema is not None:
            input_schema.validator(schema)
        return WorkflowDefinition(
            func,
            name if name is not None else f"{module_name}.{func.__qualname__}",
            contract.kind,
            contract.version,
            description,
            hidden,
            (
                presentation.model_copy(deep=True)
                if presentation is not None
                else presentation_models.WorkflowPresentation()
            ),
            schema,
        )

    return decorate
