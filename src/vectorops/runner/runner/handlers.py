"""Typed operation handlers behind a checked request-dispatch boundary."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from contextlib import aclosing
from dataclasses import dataclass
from functools import partial
import typing
from uuid import UUID, uuid4

import pydantic

from vectorops.runner import models
from vectorops.runner import global_config
from vectorops.runner.authentication.models import CredentialStorageError
from vectorops.runner.runner import context
from vectorops.runner.runner.activity_context import ActivityExecutionContext
from vectorops.runner.runner import streaming
from vectorops.runner.runner.errors import (
    AuthorizationPersistenceError,
    ReplayMismatchError,
)
from vectorops.runner.runner.history import WorkflowHistory


class HandlerRuntime(typing.Protocol):
    history: WorkflowHistory
    workflow: models.Workflow

    async def prepare_workflow(
        self, workflow: models.Workflow, worktree_id: typing.Optional[UUID] = None
    ) -> models.Workflow: ...

    async def recorded(
        self, operation: typing.Optional[models.WorkflowOperation]
    ) -> typing.Optional[models.WorkflowStep]: ...

    async def append(
        self, operation: models.WorkflowOperation, outcome: models.StepOutcome
    ) -> models.WorkflowStep: ...

    async def update(self, step: models.WorkflowStep) -> None: ...

    def start_child(
        self, workflow: models.Workflow, description: typing.Optional[str] = None
    ) -> asyncio.Task[models.WorkflowStep]: ...

    def start_agent(
        self,
        workflow: models.Workflow,
        spawn_id: str,
        description: typing.Optional[str],
    ) -> None: ...

    async def cancel_child(
        self, workflow: models.Workflow, reason: typing.Optional[str]
    ) -> models.WorkflowStep: ...

    def prepare_cancellation(
        self, workflow: models.Workflow, operation: models.WorkflowCancelOperation
    ) -> None: ...

    def failure(self, exc: Exception) -> models.StepFailed: ...

    def activity_context(
        self, step: models.WorkflowStep
    ) -> ActivityExecutionContext: ...


R = typing.TypeVar("R", bound=context.OperationRequest, contravariant=True)


@dataclass(frozen=True)
class DeferredResponse:
    step: models.WorkflowStep
    invoke: Callable[[], Awaitable[context.OperationResponse]]
    reconstruct: bool = False


async def prepare_response(
    runtime: HandlerRuntime,
    operation: models.WorkflowOperation,
    initial: models.StepOutcome,
    resolve: Callable[[models.WorkflowStep], Awaitable[context.OperationResponse]],
) -> DeferredResponse:
    """Reserve or replay the invocation before creating its deferred execution."""
    step = await runtime.recorded(operation)
    if step is None:
        step = await runtime.append(operation, initial)
    return DeferredResponse(step, partial(resolve, step))


HandlerResponse: typing.TypeAlias = typing.Union[
    context.OperationResponse, DeferredResponse
]


class OperationHandler(typing.Protocol[R]):
    async def execute(self, request: R) -> HandlerResponse: ...


class HandlerRegistry:
    def __init__(self) -> None:
        self._handlers: dict[
            str,
            Callable[[context.OperationRequest], Awaitable[HandlerResponse]],
        ] = {}

    def register(self, request_type: type[R], handler: OperationHandler[R]) -> None:
        """Narrow requests once at the heterogeneous registry boundary."""
        kind = request_type.kind
        if kind in self._handlers:
            raise ValueError(f"handler already registered for {kind}")

        async def dispatch(
            request: context.OperationRequest,
        ) -> HandlerResponse:
            if not isinstance(request, request_type):
                raise TypeError(f"invalid request type for {kind}")
            return await handler.execute(request)

        self._handlers[kind] = dispatch

    async def dispatch(self, request: context.OperationRequest) -> HandlerResponse:
        return await self._handlers[request.kind](request)


class ActivityHandler:
    def __init__(self, runtime: HandlerRuntime) -> None:
        self.runtime = runtime

    async def execute(self, request: context.ActivityRequest) -> DeferredResponse:
        response = await prepare_response(
            self.runtime,
            request.operation,
            models.StepPending(),
            partial(self._resolve, request),
        )
        return DeferredResponse(
            response.step,
            response.invoke,
            reconstruct=isinstance(request.invoke, context.ActivityReconstruction)
            and request.invoke.applies(response.step),
        )

    async def _resolve(
        self, request: context.ActivityRequest, step: models.WorkflowStep
    ) -> context.ActivityResponse:
        reconstruct = isinstance(
            request.invoke, context.ActivityReconstruction
        ) and request.invoke.applies(step)
        if step.outcome.kind == "pending" or reconstruct:
            try:
                outcome: models.StepOutcome = models.StepCompleted(
                    result=(
                        await request.invoke.invoke(
                            self.runtime.activity_context(step), step
                        )
                        if isinstance(request.invoke, context.ActivityReconstruction)
                        else await request.invoke(self.runtime.activity_context(step))
                    )
                )
            except (
                AuthorizationPersistenceError,
                CredentialStorageError,
                global_config.ConfigurationError,
                ReplayMismatchError,
            ):
                raise
            except Exception as exc:
                outcome = self.runtime.failure(exc)
            if step.outcome.kind == "pending":
                step = step.model_copy(update={"outcome": outcome})
                await self.runtime.update(step)
            elif step.outcome != outcome:
                raise ReplayMismatchError("activity outcome differs from replay")
        if step.outcome.kind not in ("completed", "failed"):
            raise ReplayMismatchError("activity has an invalid outcome")
        return context.ActivityResponse(step.outcome)


class StreamingActivityHandler:
    def __init__(self, runtime: HandlerRuntime) -> None:
        self.runtime = runtime

    async def execute(
        self, request: context.StreamingActivityRequest
    ) -> DeferredResponse:
        operation = request.operation
        if request.input_factory is not None and not operation.replay_ignores_input:
            raise ValueError("deferred input requires informational replay inputs")
        step = await self.runtime.recorded(operation)
        if step is None:
            if request.input_factory is not None:
                operation = models.StepOperation(
                    kind=operation.kind,
                    name=operation.name,
                    version=operation.version,
                    input=request.input_factory(),
                )
            step = await self.runtime.append(operation, models.StepStreaming())
        return DeferredResponse(step, partial(self._resolve, request, step))

    async def _resolve(
        self, request: context.StreamingActivityRequest, step: models.WorkflowStep
    ) -> context.ActivityResponse:
        """Replace one activity snapshot per yield and finalize only after exhaustion."""
        if step.outcome.kind in ("completed", "failed"):
            return context.ActivityResponse(step.outcome)
        if step.outcome.kind != "streaming":
            raise ReplayMismatchError("streaming activity has an invalid outcome")
        final_result: pydantic.JsonValue = None
        final_seen = False
        stream = request.invoke(self.runtime.activity_context(step))
        async with aclosing(stream):
            while True:
                try:
                    item = await anext(stream)
                    if not isinstance(
                        item, (streaming.ActivityDelta, streaming.ActivityFinal)
                    ):
                        raise TypeError("streamable activity yielded unsupported item")
                    if final_seen:
                        raise ValueError("streamable activity yielded after final()")
                    if item.kind == "delta":
                        snapshot = models.StepStreaming(state=item.value)
                    elif item.kind == "final":
                        final_result = models.StepCompleted(result=item.value).result
                        final_seen = True
                        snapshot = models.StepStreaming(state=final_result)
                    else:
                        raise TypeError("streamable activity yielded unsupported item")
                except StopAsyncIteration:
                    if final_seen:
                        break
                    outcome = self.runtime.failure(
                        ValueError("streamable activity completed without final()")
                    )
                    await self.runtime.update(
                        step.model_copy(update={"outcome": outcome})
                    )
                    return context.ActivityResponse(outcome)
                except (CredentialStorageError, global_config.ConfigurationError):
                    raise
                except Exception as exc:
                    outcome = self.runtime.failure(exc)
                    await self.runtime.update(
                        step.model_copy(update={"outcome": outcome})
                    )
                    return context.ActivityResponse(outcome)
                step = step.model_copy(
                    update={
                        "outcome": snapshot,
                        "metrics": (
                            item.metrics if item.metrics is not None else step.metrics
                        ),
                    }
                )
                await self.runtime.update(step)
        completed = models.StepCompleted(result=final_result)
        await self.runtime.update(step.model_copy(update={"outcome": completed}))
        return context.ActivityResponse(completed)


class SpawnHandler:
    def __init__(self, runtime: HandlerRuntime) -> None:
        self.runtime = runtime

    async def execute(self, request: context.SpawnRequest) -> context.SpawnResponse:
        step = await self.runtime.recorded(None)
        definition = request.reference
        if step is not None:
            operation = require_spawn(step)
            child = await self.runtime.history.get_workflow(operation.child_workflow_id)
            if (
                child.definition_ref != definition
                or operation.worktree_id != request.worktree_id
                or operation.persistent_agent != request.persistent_agent
                or child.input != request.input
                or child.agent_task_schema != request.agent_task_schema
                or (
                    request.contract_kind is not None
                    and child.kind != request.contract_kind
                )
            ):
                raise ReplayMismatchError("child configuration differs from replay")
        else:
            child = models.Workflow(
                id=uuid4().hex,
                definition_ref=definition,
                input=request.input,
                agent_task_schema=request.agent_task_schema,
                kind=(
                    "workflow"
                    if request.contract_kind is None
                    else request.contract_kind
                ),
                version=1 if request.version is None else request.version,
            )
            child = await self.runtime.prepare_workflow(child, request.worktree_id)
            child = child.model_copy(
                update={
                    "presentation": child.presentation.with_overrides(
                        request.presentation
                    )
                }
            )
            await self.runtime.history.save_workflow(child)
            step = await self.runtime.append(
                models.WorkflowSpawnOperation(
                    child_workflow_id=child.id,
                    description=request.description,
                    worktree_id=request.worktree_id,
                    persistent_agent=request.persistent_agent,
                ),
                models.StepCompleted(),
            )
            if not request.persistent_agent:
                self.runtime.start_child(child, request.description)
        if request.persistent_agent:
            self.runtime.start_agent(child, step.id, require_spawn(step).description)
        return context.SpawnResponse(
            context.ChildWorkflowHandle(self.runtime.workflow.id, child.id, step.id)
        )


def require_spawn(step: models.WorkflowStep) -> models.WorkflowSpawnOperation:
    """Require a validated spawn record before reading child identity."""
    if step.operation.kind != "workflow.spawn":
        raise ReplayMismatchError("expected a workflow spawn operation")
    if step.outcome.kind != "completed":
        raise ReplayMismatchError("expected a successful workflow spawn")
    return typing.cast(models.WorkflowSpawnOperation, step.operation)


class _ChildCompletionHandler:
    def __init__(self, runtime: HandlerRuntime) -> None:
        self.runtime = runtime

    async def child_for_spawn(self, spawn_id: str) -> models.Workflow:
        spawn = await self.runtime.history.get_step(spawn_id)
        if spawn.workflow_id != self.runtime.workflow.id:
            raise ReplayMismatchError("join references another workflow's spawn")
        operation = require_spawn(spawn)
        return await self.runtime.history.get_workflow(operation.child_workflow_id)

    async def prepare(
        self,
        operation: typing.Union[
            models.WorkflowJoinOperation, models.WorkflowCancelOperation
        ],
    ) -> DeferredResponse:
        children = [
            await self.child_for_spawn(spawn_id)
            for spawn_id in operation.spawn_step_ids
        ]
        response = await prepare_response(
            self.runtime,
            operation,
            models.StepWaiting(),
            partial(self._resolve, operation),
        )
        if operation.kind == "workflow.cancel":
            for child in children:
                self.runtime.prepare_cancellation(child, operation)
        return response

    async def completion_outcome(
        self, reference: models.ChildWorkflowCompletion
    ) -> models.ChildOutcome:
        child = await self.child_for_spawn(reference.spawn_step_id)
        completion = await self.runtime.history.get_step(reference.completion_step_id)
        if completion.workflow_id != child.id:
            raise ReplayMismatchError("join references another child's completion")
        if completion.operation.kind != "workflow.complete":
            raise ReplayMismatchError("expected a workflow completion")
        if completion.outcome.kind not in ("completed", "failed", "cancelled"):
            raise ReplayMismatchError("join references an invalid child completion")
        return completion.outcome

    async def _resolve(
        self,
        operation: typing.Union[
            models.WorkflowJoinOperation, models.WorkflowCancelOperation
        ],
        step: models.WorkflowStep,
    ) -> context.JoinResponse:
        if step.outcome.kind == "waiting":
            children = [
                await self.child_for_spawn(spawn_id)
                for spawn_id in operation.spawn_step_ids
            ]
            if operation.kind == "workflow.cancel":
                completions = await asyncio.gather(
                    *(
                        self.runtime.cancel_child(child, operation.reason)
                        for child in children
                    )
                )
            else:
                completions = await asyncio.gather(
                    *(
                        asyncio.shield(self.runtime.start_child(child))
                        for child in children
                    )
                )
            references = [
                models.ChildWorkflowCompletion(
                    spawn_step_id=spawn_id, completion_step_id=completion.id
                )
                for spawn_id, completion in zip(
                    operation.spawn_step_ids, completions, strict=True
                )
            ]
            step = step.model_copy(
                update={"outcome": models.StepJoined(child_completions=references)}
            )
            await self.runtime.update(step)
        if step.outcome.kind == "failed":
            return context.JoinResponse([], error=step.outcome.error)
        if step.outcome.kind != "joined":
            raise ReplayMismatchError("join has an invalid outcome")
        outcomes: list[models.ChildOutcome] = []
        for reference in step.outcome.child_completions:
            outcomes.append(await self.completion_outcome(reference))
        if (
            operation.kind == "workflow.join"
            and operation.failure_policy == "propagate"
        ):
            for outcome in outcomes:
                if outcome.kind == "failed":
                    return context.JoinResponse(outcomes, error=outcome.error)
        return context.JoinResponse(outcomes)


class JoinHandler(_ChildCompletionHandler):
    async def execute(self, request: context.JoinRequest) -> DeferredResponse:
        return await self.prepare(request.operation)


class NextCompletedHandler(_ChildCompletionHandler):
    async def execute(self, request: context.NextCompletedRequest) -> DeferredResponse:
        for handle in request.handles:
            child = await self.child_for_spawn(handle.spawn_step_id)
            if (
                handle.parent_workflow_id != self.runtime.workflow.id
                or handle.workflow_id != child.id
            ):
                raise ValueError("child handle identity differs from its spawn")
        return await prepare_response(
            self.runtime,
            request.operation,
            models.StepWaiting(),
            partial(self._next, request),
        )

    async def _next(
        self, request: context.NextCompletedRequest, step: models.WorkflowStep
    ) -> context.NextCompletedResponse:
        """Use committed order, never task callback order, and retain the exact selection."""
        handles = {handle.workflow_id: handle for handle in request.handles}
        if step.outcome.kind == "waiting":
            tasks = {
                identifier: self.runtime.start_child(
                    await self.runtime.history.get_workflow(identifier)
                )
                for identifier in handles
            }
            while True:
                completion = await self.runtime.history.first_completion(tuple(handles))
                if completion is not None:
                    settled = await asyncio.shield(tasks[completion.workflow_id])
                    if settled.id != completion.id:
                        raise ReplayMismatchError(
                            "child terminal head changed during selection"
                        )
                    reference = models.ChildWorkflowCompletion(
                        spawn_step_id=handles[completion.workflow_id].spawn_step_id,
                        completion_step_id=completion.id,
                    )
                    step = step.model_copy(
                        update={
                            "outcome": models.StepJoined(child_completions=[reference])
                        }
                    )
                    await self.runtime.update(step)
                    break
                for task in tasks.values():
                    if task.done():
                        task.result()
                pending = [task for task in tasks.values() if not task.done()]
                if not pending:
                    if (
                        await self.runtime.history.first_completion(tuple(handles))
                        is not None
                    ):
                        continue
                    raise ReplayMismatchError(
                        "child finished without a committed terminal head"
                    )
                await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
        if step.outcome.kind != "joined":
            raise ReplayMismatchError("next_completed has an invalid outcome")
        reference = step.outcome.child_completions[0]
        handle = next(
            handle
            for handle in request.handles
            if handle.spawn_step_id == reference.spawn_step_id
        )
        return context.NextCompletedResponse(
            context.ChildCompletion(
                handle=handle, outcome=await self.completion_outcome(reference)
            )
        )


class CancelHandler(_ChildCompletionHandler):
    async def execute(self, request: context.CancelRequest) -> DeferredResponse:
        return await self.prepare(request.operation)
