"""Execution-local index and recorded mailbox operations for persistent children."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import dataclass, field
from contextlib import nullcontext
from typing import Literal, Optional, TYPE_CHECKING

import pydantic

from vectorops.runner import input_schema, models
from vectorops.runner.runner import agent_roster
from vectorops.runner.runner import context, handlers, mailbox
from vectorops.runner.runner.errors import ReplayMismatchError

if TYPE_CHECKING:
    from vectorops.runner.runner.session import ExecutionSession


class AgentConflict(ValueError):
    pass


class ResultRef(pydantic.BaseModel):
    agent_id: str
    turn_id: Optional[str]
    completion_step_id: str


@dataclass
class Agent:
    parent_id: str
    spawn_id: str
    config: models.Workflow
    label: Optional[str]
    parent_live: asyncio.Event
    opened: asyncio.Event = field(default_factory=asyncio.Event)
    ready: asyncio.Event = field(default_factory=asyncio.Event)
    turn_id: Optional[str] = None
    terminal: Optional[models.WorkflowStep] = None
    error: Optional[Exception] = None
    roster_description: Optional[str] = None


class AgentTurns:
    def __init__(
        self, publish: Optional[Callable[[tuple[agent_roster.Entry, ...]], None]] = None
    ) -> None:
        self.agents: dict[str, Agent] = {}
        self._publish = publish
        self._children: dict[str, agent_roster.Entry] = {}
        self.received: dict[str, str] = {}
        self.replies: dict[str, str] = {}
        self.selected: set[str] = set()
        self.delivered: set[str] = set()
        self.admission: dict[str, asyncio.Lock] = {}
        self.selection: dict[str, asyncio.Lock] = {}
        self.inputs: dict[str, dict[str, ResultRef | mailbox.InputRequest]] = {}
        self.tickets: dict[str, str] = {}
        self.changed = asyncio.Event()

    def notify(self) -> None:
        old, self.changed = self.changed, asyncio.Event()
        old.set()
        self.publish_roster()

    def start_child(
        self, parent: str, workflow: models.Workflow, description: Optional[str]
    ) -> None:
        if self._publish is not None:
            self._children[workflow.id] = agent_roster.Entry(
                workflow_id=workflow.id,
                parent_workflow_id=parent,
                reference=workflow.definition_ref,
                name=workflow.name,
                description=description or workflow.description,
                status="running",
            )
            self.publish_roster()

    def finish_child(self, workflow_id: str) -> None:
        if self._children.pop(workflow_id, None) is not None:
            self.publish_roster()

    def publish_roster(self) -> None:
        if self._publish is None:
            return
        entries = list(self._children.values())
        for agent in self.agents.values():
            if (
                not agent.parent_live.is_set()
                or agent.error is not None
                or agent.terminal is not None
            ):
                continue
            entries.append(
                agent_roster.Entry(
                    workflow_id=agent.config.id,
                    parent_workflow_id=agent.parent_id,
                    reference=agent.config.definition_ref,
                    name=agent.config.name,
                    description=agent.roster_description or agent.label,
                    status=self._active_status(agent),
                )
            )
        self._publish(tuple(entries))

    def owned(self, parent: str, identifier: str) -> Agent:
        agent = self.agents.get(identifier)
        if agent is None or agent.parent_id != parent:
            raise AgentConflict("unknown agent")
        return agent

    def children(self, parent: str) -> list[Agent]:
        return [agent for agent in self.agents.values() if agent.parent_id == parent]

    async def caught_up(self, agents: list[Agent]) -> None:
        for agent in agents:
            if agent.opened.is_set():
                await agent.ready.wait()
            if agent.error is not None:
                raise agent.error

    def events(
        self, agent: Agent, *, include_delivered: bool = False
    ) -> list[ResultRef]:
        events: list[ResultRef] = []
        turn = agent.turn_id
        reply = None if turn is None else self.replies.get(turn)
        if reply is not None:
            events.append(
                ResultRef(
                    agent_id=agent.config.id, turn_id=turn, completion_step_id=reply
                )
            )
        terminal = agent.terminal
        if terminal is not None and (
            terminal.outcome.kind == "failed" or (turn is not None and reply is None)
        ):
            events.append(
                ResultRef(
                    agent_id=agent.config.id,
                    turn_id=turn if reply is None else None,
                    completion_step_id=terminal.id,
                )
            )
        return [
            event
            for event in events
            if include_delivered or event.completion_step_id not in self.selected
        ]

    def busy(self, agent: Agent) -> bool:
        return agent.turn_id is not None and not any(
            event.turn_id == agent.turn_id
            and event.completion_step_id in self.delivered
            for event in self.events(agent, include_delivered=True)
        )

    def workflow_status(self, agent: Agent) -> str:
        """Describe worker execution independently of pending result delivery."""
        if agent.terminal is not None:
            return agent.terminal.outcome.kind
        return self._active_status(agent)

    def _active_status(self, agent: Agent) -> Literal["waiting", "queued", "running"]:
        turn = agent.turn_id
        if turn is None or turn in self.replies:
            return "waiting"
        if self.received.get(agent.config.id) != turn:
            return "queued"
        return "running"

    def observe(self, step: models.WorkflowStep) -> None:
        if not isinstance(step.operation, models.StepOperation) or not isinstance(
            step.outcome, models.StepCompleted
        ):
            return
        operation, result = step.operation, step.outcome.result
        if operation.kind == "agent.send":
            agent = self.owned(step.workflow_id, str(operation.input["agent_id"]))
            agent.turn_id = step.id
            agent.opened.set()
        elif operation.kind == "agent.receive":
            self.received[step.workflow_id] = str(result)
        elif operation.kind == "agent.reply":
            self.replies[str(operation.input["turn_id"])] = step.id
        elif operation.kind in ("agent.drain", "agent.input"):
            queue = self.inputs.get(step.workflow_id, {})
            for ref in selected_results(step):
                self.selected.add(ref.completion_step_id)
                queue.pop(ref.completion_step_id, None)
            if (
                operation.kind == "agent.input"
                and operation.input.get("human") is not None
            ):
                previous = self.tickets.pop(step.workflow_id, None)
                if isinstance(result, dict) and isinstance(
                    ticket := result.get("ticket"), str
                ):
                    self.tickets[step.workflow_id] = ticket
                elif previous is not None:
                    queue.pop(previous, None)
        else:
            return
        self.notify()

    def deliver(self, step: models.WorkflowStep) -> None:
        refs = selected_results(step)
        if refs:
            self.delivered.update(ref.completion_step_id for ref in refs)
            self.notify()


def selected_results(step: models.WorkflowStep) -> list[ResultRef]:
    if not isinstance(step.outcome, models.StepCompleted):
        return []
    result = step.outcome.result
    if step.operation.kind == "agent.drain" and isinstance(result, list):
        return [ResultRef.model_validate(ref) for ref in result]
    if (
        step.operation.kind == "agent.input"
        and isinstance(result, dict)
        and result.get("kind") == "agent"
    ):
        return [ResultRef.model_validate(result["event"])]
    return []


class AgentHandler:
    def __init__(self, session: ExecutionSession, turns: AgentTurns) -> None:
        self.session = session
        self.turns = turns

    async def execute(self, request: context.AgentRequest) -> handlers.HandlerResponse:
        operation = request.operation
        if operation.kind != "agent.reply":
            return await handlers.prepare_response(
                self.session, operation, models.StepPending(), self.resolve
            )
        step = await self.session.recorded(operation)
        if step is None:
            try:
                agent = self.worker()
                turn = self.turns.received.get(agent.config.id)
                if (
                    turn is None
                    or turn != operation.input["turn_id"]
                    or turn != agent.turn_id
                    or turn in self.turns.replies
                ):
                    raise AgentConflict("reply must match an unanswered task")
                outcome: models.StepCompleted | models.StepFailed = (
                    models.StepCompleted()
                )
            except AgentConflict as exc:
                outcome = self.session.failure(exc)
            step = await self.session.append(operation, outcome)
        return self.response(step.outcome)

    def worker(self) -> Agent:
        agent = self.turns.agents.get(self.session.workflow.id)
        if agent is None:
            raise AgentConflict("workflow is not a persistent agent")
        return agent

    async def resolve(self, step: models.WorkflowStep) -> context.OperationResponse:
        if isinstance(step.outcome, models.StepPending):
            lock = self.lock_for(step)
            async with lock:
                try:
                    outcome: models.StepCompleted | models.StepFailed = (
                        models.StepCompleted(result=await self.live(step))
                    )
                except AgentConflict as exc:
                    outcome = self.session.failure(exc)
                step = step.model_copy(update={"outcome": outcome})
                await self.session.update(step)
        if isinstance(step.outcome, models.StepCompleted):
            result = step.outcome.result
            if step.operation.kind == "agent.receive":
                task = await self.session.history.get_step(str(result))
                if (
                    not isinstance(task.operation, models.StepOperation)
                    or task.operation.kind != "agent.send"
                    or task.operation.input.get("agent_id") != step.workflow_id
                ):
                    raise ReplayMismatchError("invalid agent task reference")
                result = {"id": task.id, "input": task.operation.input["input"]}
            elif step.operation.kind == "agent.drain":
                result = [await self.render(ref) for ref in selected_results(step)]
            elif step.operation.kind == "agent.input" and (
                refs := selected_results(step)
            ):
                result = {"kind": "agent", "event": await self.render(refs[0])}
            return context.ActivityResponse(models.StepCompleted(result=result))
        return self.response(step.outcome)

    def lock_for(self, step: models.WorkflowStep) -> asyncio.Lock | nullcontext[None]:
        if (
            isinstance(step.operation, models.StepOperation)
            and step.operation.kind == "agent.send"
        ):
            return self.turns.admission.setdefault(
                str(step.operation.input["agent_id"]), asyncio.Lock()
            )
        if step.operation.kind in ("agent.drain", "agent.input", "agent.receive"):
            return self.turns.selection.setdefault(step.workflow_id, asyncio.Lock())
        return nullcontext()

    @staticmethod
    def response(outcome: models.StepOutcome) -> context.ActivityResponse:
        if not isinstance(outcome, (models.StepFailed, models.StepCompleted)):
            raise ReplayMismatchError("invalid agent operation outcome")
        return context.ActivityResponse(outcome)

    async def live(self, step: models.WorkflowStep) -> pydantic.JsonValue:
        operation = step.operation
        assert isinstance(operation, models.StepOperation)
        owner = step.workflow_id
        match operation.kind:
            case "agent.send" | "agent.resolve":
                agent = self.turns.owned(owner, str(operation.input["agent_id"]))
                await self.turns.caught_up([agent])
                if operation.kind == "agent.resolve":
                    return agent.spawn_id
                if agent.terminal is not None:
                    raise AgentConflict("agent is closed")
                if self.turns.busy(agent):
                    raise AgentConflict("agent is busy")
                if (schema := agent.config.agent_task_schema) is not None:
                    try:
                        input_schema.validate(
                            schema, operation.input["input"], field="task"
                        )
                    except input_schema.InputValidationError as exc:
                        raise AgentConflict(str(exc)) from exc
                return {"agent_id": agent.config.id, "turn_id": step.id}
            case "agent.receive":
                agent = self.worker()
                await agent.parent_live.wait()
                while True:
                    changed = self.turns.changed
                    turn = agent.turn_id
                    received = self.turns.received.get(owner)
                    if received is not None and received not in self.turns.replies:
                        raise AgentConflict("reply before receiving another task")
                    if turn is not None and turn != received:
                        return turn
                    await self.session.park_agent(step.id, changed)
            case "agent.drain" | "agent.input" | "agent.list":
                agents = self.turns.children(owner)
                await self.turns.caught_up(agents)
                if operation.kind == "agent.list":
                    return [
                        {
                            "agent_id": agent.config.id,
                            "workflow_id": agent.config.id,
                            "workflow_status": self.turns.workflow_status(agent),
                            "turn_id": agent.turn_id,
                            "label": agent.label,
                            "status": (
                                "closed"
                                if agent.terminal
                                else "busy" if self.turns.busy(agent) else "idle"
                            ),
                        }
                        for agent in agents
                    ]
                return await self.select(step)
            case _:
                raise AgentConflict("unknown agent operation")

    async def select(self, step: models.WorkflowStep) -> pydantic.JsonValue:
        """Read one ready queue; durable history owns selections, not wakeups."""
        operation = step.operation
        assert isinstance(operation, models.StepOperation)
        spec = operation.input.get("human")
        host = self.session.mailbox
        owner = step.workflow_id
        queue = self.turns.inputs.setdefault(owner, {})

        def fill() -> None:
            for agent in self.turns.children(owner):
                if agent.error is not None:
                    raise agent.error
                for event in self.turns.events(agent):
                    queue.setdefault(event.completion_step_id, event)

        if operation.kind == "agent.drain":
            fill()
            refs: list[pydantic.JsonValue] = [
                ref.model_dump(mode="json")
                for ref in queue.values()
                if isinstance(ref, ResultRef)
            ]
            return refs[:16]

        ticket: Optional[str] = None
        if spec is not None:
            if host is None:
                raise AgentConflict("human input requires a mailbox")
            previous = self.turns.tickets.get(owner)
            if previous is not None:
                request = await host.store.get_input(previous)
                if request.status != "cancelled":
                    ticket = previous
            if ticket is None:
                await host.open(step.id, mailbox.InputSpec.model_validate(spec))
                ticket = step.id
            self.turns.tickets[owner] = ticket

        def answered(request: mailbox.InputRequest) -> None:
            if request.status == "answered" and request.request_id not in queue:
                queue[request.request_id] = request
                self.turns.notify()

        with (
            host.listen(ticket, answered)
            if host is not None and ticket is not None
            else nullcontext()
        ):
            if host is not None and ticket is not None:
                answered(await host.store.get_input(ticket))
            while True:
                changed = self.turns.changed
                fill()
                for item in queue.values():
                    if isinstance(item, ResultRef):
                        result: dict[str, pydantic.JsonValue] = {
                            "kind": "agent",
                            "event": item.model_dump(mode="json"),
                        }
                        if ticket is not None:
                            result["ticket"] = ticket
                        return result
                    if item.request_id == ticket:
                        return {"kind": "user", "message": item.response}
                if ticket is None:
                    await changed.wait()
                else:
                    await self.session.wait_for_chat(step.id, ticket, changed)

    async def render(self, ref: ResultRef) -> dict[str, pydantic.JsonValue]:
        step = await self.session.history.get_step(ref.completion_step_id)
        if step.workflow_id != ref.agent_id:
            raise ReplayMismatchError("invalid agent result reference")
        event: dict[str, pydantic.JsonValue] = {
            "kind": (
                "agent.turn.completed"
                if ref.turn_id is not None
                else "agent.worker.failed"
            ),
            "agent_id": ref.agent_id,
        }
        if ref.turn_id is not None:
            event["turn_id"] = ref.turn_id
        if (
            isinstance(step.operation, models.StepOperation)
            and step.operation.kind == "agent.reply"
            and step.operation.input.get("turn_id") == ref.turn_id
        ):
            event.update(status="succeeded", result=step.operation.input["result"])
        elif step.operation.kind == "workflow.complete":
            event.update(
                status="cancelled" if step.outcome.kind == "cancelled" else "failed",
                summary=(
                    "Worker stopped."
                    if step.outcome.kind == "cancelled"
                    else "Worker exited without completing its work."
                ),
            )
        else:
            raise ReplayMismatchError("invalid agent completion step")
        return event
