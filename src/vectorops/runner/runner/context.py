"""Runtime context passed to workflow entry points."""

from __future__ import annotations

from collections.abc import AsyncGenerator, Awaitable, Callable
from collections.abc import Generator
from dataclasses import dataclass, field, replace
from pathlib import Path
import typing
from uuid import UUID

import pydantic

from vectorops.runner import models, presentation as presentation_models
from vectorops.runner.references import WorkflowReference
from vectorops.runner.runner.activity_context import ActivityExecutionContext
from vectorops.runner.runner.errors import ActivityError
from vectorops.runner.runner import inbox
from vectorops.runner.runner.project import RunnerProject
from vectorops.runner.runner.streaming import StreamItem


@dataclass(frozen=True)
class ActivityReconstruction:
    """Run orchestration for pending calls and selected recorded outcomes."""

    invoke: Callable[
        [ActivityExecutionContext, models.WorkflowStep], Awaitable[pydantic.JsonValue]
    ]
    replay_when: typing.Optional[Callable[[models.WorkflowStep], bool]] = None

    def applies(self, step: models.WorkflowStep) -> bool:
        return self.replay_when is None or self.replay_when(step)


ActivityInvocation: typing.TypeAlias = typing.Union[
    Callable[[ActivityExecutionContext], Awaitable[pydantic.JsonValue]],
    ActivityReconstruction,
]


@dataclass(frozen=True)
class ActivityRequest:
    kind: typing.ClassVar[typing.Literal["activity"]] = "activity"
    operation: models.StepOperation
    invoke: ActivityInvocation


@dataclass(frozen=True)
class StreamingActivityRequest:
    kind: typing.ClassVar[typing.Literal["streaming"]] = "streaming"
    operation: models.StepOperation
    invoke: Callable[[ActivityExecutionContext], AsyncGenerator[StreamItem, None]]
    input_factory: typing.Optional[Callable[[], dict[str, pydantic.JsonValue]]] = None


@dataclass(frozen=True)
class SpawnRequest:
    kind: typing.ClassVar[typing.Literal["spawn"]] = "spawn"
    reference: str
    input: dict[str, pydantic.JsonValue]
    contract_kind: typing.Optional[str] = None
    version: typing.Optional[int] = None
    description: typing.Optional[str] = None
    worktree_id: typing.Optional[UUID] = None
    presentation: typing.Optional[presentation_models.WorkflowPresentationOverride] = (
        None
    )
    persistent_agent: bool = False
    agent_task_schema: typing.Optional[dict[str, pydantic.JsonValue]] = None


@dataclass(frozen=True)
class AgentRequest:
    kind: typing.ClassVar[typing.Literal["agent"]] = "agent"
    operation: models.StepOperation


@dataclass(frozen=True)
class JoinRequest:
    kind: typing.ClassVar[typing.Literal["join"]] = "join"
    operation: models.WorkflowJoinOperation


@dataclass(frozen=True)
class CancelRequest:
    kind: typing.ClassVar[typing.Literal["cancel"]] = "cancel"
    operation: models.WorkflowCancelOperation


@dataclass(frozen=True)
class NextCompletedRequest:
    kind: typing.ClassVar[typing.Literal["next_completed"]] = "next_completed"
    operation: models.WorkflowNextCompletedOperation
    handles: tuple[ChildWorkflowHandle, ...]


@dataclass(frozen=True)
class InvokeChildRequest:
    kind: typing.ClassVar[typing.Literal["invoke_child"]] = "invoke_child"
    spawn: SpawnRequest


@dataclass(frozen=True)
class ReplayOperationRequest:
    kind: typing.ClassVar[typing.Literal["replay_operation"]] = "replay_operation"


@dataclass(frozen=True)
class ChildWorkflowHandle:
    """Child identity with a wait-only capability bound by its spawning context."""

    parent_workflow_id: str
    workflow_id: str
    spawn_step_id: str
    _wait: typing.Optional[Callable[[], Awaitable[models.ChildOutcome]]] = field(
        default=None, compare=False, repr=False, kw_only=True
    )

    def __await__(self) -> Generator[object, None, models.ChildOutcome]:
        if self._wait is None:
            raise RuntimeError(
                "awaiting a child handle requires a spawning context; use ctx.join_workflows for unbound handles"
            )
        return self._wait().__await__()


OperationRequest: typing.TypeAlias = typing.Union[
    ActivityRequest,
    StreamingActivityRequest,
    SpawnRequest,
    JoinRequest,
    CancelRequest,
    NextCompletedRequest,
    InvokeChildRequest,
    ReplayOperationRequest,
    AgentRequest,
]


@dataclass(frozen=True)
class ActivityResponse:
    kind: typing.ClassVar[typing.Literal["activity"]] = "activity"
    outcome: models.StepCompleted | models.StepFailed


@dataclass(frozen=True)
class SpawnResponse:
    kind: typing.ClassVar[typing.Literal["spawn"]] = "spawn"
    handle: ChildWorkflowHandle


@dataclass(frozen=True)
class JoinResponse:
    kind: typing.ClassVar[typing.Literal["join"]] = "join"
    outcomes: list[models.ChildOutcome]
    error: typing.Optional[models.StepError] = None


@dataclass(frozen=True)
class ChildCompletion:
    """One observed child, retaining the caller's awaitable handle."""

    handle: ChildWorkflowHandle
    outcome: models.ChildOutcome


@dataclass(frozen=True)
class NextCompletedResponse:
    kind: typing.ClassVar[typing.Literal["next_completed"]] = "next_completed"
    completion: ChildCompletion


@dataclass(frozen=True)
class ReplayOperationResponse:
    kind: typing.ClassVar[typing.Literal["replay_operation"]] = "replay_operation"
    operation: typing.Optional[models.WorkflowOperation]


OperationResponse: typing.TypeAlias = typing.Union[
    ActivityResponse,
    SpawnResponse,
    JoinResponse,
    NextCompletedResponse,
    ReplayOperationResponse,
]


class OperationSubmitter(typing.Protocol):
    async def submit(self, request: OperationRequest) -> OperationResponse: ...


class AgentTask(pydantic.BaseModel):
    id: str
    input: dict[str, pydantic.JsonValue]


@dataclass(frozen=True)
class AgentMailbox:
    context: WorkflowExecutionContext

    async def receive(self, slot: typing.Literal["tasks"]) -> AgentTask:
        return AgentTask.model_validate(
            await self.context.agent_operation("receive", slot=slot)
        )


@dataclass(frozen=True)
class AgentReply:
    context: WorkflowExecutionContext

    async def reply(self, task: AgentTask, result: pydantic.JsonValue) -> None:
        await self.context.agent_operation("reply", turn_id=task.id, result=result)


@dataclass(frozen=True)
class WorkflowExecutionContext:
    project: RunnerProject
    workflow: models.Workflow
    submitter: OperationSubmitter
    inboxes: typing.Optional[inbox.Registry] = None

    @property
    def version(self) -> int:
        """Return the durable execution version, unchanged by code upgrades on replay."""
        return self.workflow.version

    @property
    def data_path(self) -> Path:
        return self.project.data_path

    async def replay_operation(self) -> typing.Optional[models.WorkflowOperation]:
        """Inspect the next recorded operation without consuming or recording a step."""
        response = await self.submitter.submit(ReplayOperationRequest())
        if response.kind != "replay_operation":
            raise RuntimeError("executor returned an invalid replay response")
        return response.operation

    async def run_activity(
        self,
        operation: models.StepOperation,
        invoke: ActivityInvocation,
    ) -> pydantic.JsonValue:
        response = await self.submitter.submit(ActivityRequest(operation, invoke))
        if response.kind != "activity":
            raise RuntimeError("executor returned an invalid activity response")
        if response.outcome.kind == "failed":
            raise ActivityError(response.outcome.error)
        return response.outcome.result

    async def spawn_workflow(
        self,
        reference: str,
        *,
        input: typing.Optional[dict[str, pydantic.JsonValue]] = None,
        kind: typing.Optional[str] = None,
        version: typing.Optional[int] = None,
        description: typing.Optional[str] = None,
        worktree_id: typing.Optional[UUID] = None,
        presentation: typing.Optional[
            presentation_models.WorkflowPresentationOverride
        ] = None,
        persistent_agent: bool = False,
        agent_task_schema: typing.Optional[dict[str, pydantic.JsonValue]] = None,
    ) -> ChildWorkflowHandle:
        response = await self.submitter.submit(
            SpawnRequest(
                str(WorkflowReference.parse(reference)),
                {} if input is None else input,
                kind,
                version,
                description,
                worktree_id,
                presentation,
                persistent_agent,
                agent_task_schema,
            )
        )
        if response.kind != "spawn":
            raise RuntimeError("executor returned an invalid spawn response")
        handle = response.handle

        async def wait() -> models.ChildOutcome:
            return (await self.join_workflows([handle], failure_policy="collect"))[0]

        return replace(handle, _wait=wait)

    async def agent_operation(
        self, operation: str, **input: pydantic.JsonValue
    ) -> pydantic.JsonValue:
        response = await self.submitter.submit(
            AgentRequest(
                models.StepOperation(
                    kind=f"agent.{operation}", name=operation, input=input
                )
            )
        )
        if response.kind != "activity":
            raise RuntimeError("executor returned an invalid agent response")
        if response.outcome.kind == "failed":
            raise ActivityError(response.outcome.error)
        return response.outcome.result

    @property
    def mailbox(self) -> AgentMailbox:
        return AgentMailbox(self)

    @property
    def agent(self) -> AgentReply:
        return AgentReply(self)

    async def run_streaming_activity(
        self,
        operation: models.StepOperation,
        invoke: Callable[[ActivityExecutionContext], AsyncGenerator[StreamItem, None]],
        *,
        input_factory: typing.Optional[
            Callable[[], dict[str, pydantic.JsonValue]]
        ] = None,
    ) -> pydantic.JsonValue:
        response = await self.submitter.submit(
            StreamingActivityRequest(operation, invoke, input_factory)
        )
        if response.kind != "activity":
            raise RuntimeError("executor returned an invalid activity response")
        if response.outcome.kind == "failed":
            raise ActivityError(response.outcome.error)
        return response.outcome.result

    async def join_workflows(
        self,
        handles: list[ChildWorkflowHandle],
        *,
        failure_policy: typing.Literal["propagate", "collect"] = "propagate",
    ) -> list[models.ChildOutcome]:
        if any(handle.parent_workflow_id != self.workflow.id for handle in handles):
            raise ValueError("child handles must belong to this workflow")
        response = await self.submitter.submit(
            JoinRequest(
                models.WorkflowJoinOperation(
                    spawn_step_ids=[handle.spawn_step_id for handle in handles],
                    failure_policy=failure_policy,
                )
            )
        )
        if response.kind != "join":
            raise RuntimeError("executor returned an invalid join response")
        if response.error is not None:
            raise ActivityError(response.error)
        return response.outcomes

    async def next_completed(
        self, handles: list[ChildWorkflowHandle]
    ) -> ChildCompletion:
        """Record the earliest committed completion; waiting never cancels children.

        Remove the returned handle before calling again to consume another child.
        Failures and cancellations are returned as outcomes, not raised.
        """
        candidates = tuple(handles)
        if any(handle.parent_workflow_id != self.workflow.id for handle in candidates):
            raise ValueError("child handles must belong to this workflow")
        operation = models.WorkflowNextCompletedOperation(
            spawn_step_ids=[handle.spawn_step_id for handle in candidates]
        )
        response = await self.submitter.submit(
            NextCompletedRequest(operation, candidates)
        )
        if response.kind != "next_completed":
            raise RuntimeError("executor returned an invalid next_completed response")
        return response.completion

    async def cancel_workflows(
        self,
        handles: list[ChildWorkflowHandle],
        *,
        reason: typing.Optional[str] = None,
    ) -> list[models.ChildOutcome]:
        """Persist cancellation intent and wait for selected child subtrees to settle."""
        if any(handle.parent_workflow_id != self.workflow.id for handle in handles):
            raise ValueError("child handles must belong to this workflow")
        response = await self.submitter.submit(
            CancelRequest(
                models.WorkflowCancelOperation(
                    spawn_step_ids=[handle.spawn_step_id for handle in handles],
                    reason=reason,
                )
            )
        )
        if response.kind != "join":
            raise RuntimeError("executor returned an invalid cancellation response")
        if response.error is not None:
            raise ActivityError(response.error)
        return response.outcomes
