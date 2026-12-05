import asyncio
from pathlib import Path
import shutil
from unittest.mock import patch

import pytest

from tests.runner.test_branching import path
from vectorops.runner import models
from vectorops.runner.runner import branching, mailbox, session
from vectorops.runner.runner.sqlite_history import SQLiteHistory
from vectorops.runner.runner.workflow import WorkflowRunner


@pytest.fixture
def agent_runner(workspace: Path) -> WorkflowRunner:
    example = Path(__file__).parents[1] / "fixtures/scripts/agent_turns.py"
    shutil.copyfile(example, workspace / "workflows/agent_turns.py")
    return WorkflowRunner(workspace)


async def test_agent_turns_continue_and_stop_idle(agent_runner: WorkflowRunner) -> None:
    first, second, listing, followup, stopped = await agent_runner.run(
        "agent_turns:two_turns"
    )
    assert [first["event"]["result"], second["event"]["result"]] == [2, 5]
    assert listing["agents"][0]["status"] == "idle"
    assert followup["agent_id"] == first["event"]["agent_id"]
    assert followup["turn_id"] != first["event"]["turn_id"]
    assert stopped["status"] == "closed"
    assert await agent_runner.resume() == [first, second, listing, followup, stopped]


async def test_failure_is_delivered_without_reply(agent_runner: WorkflowRunner) -> None:
    receipt, response, agents, unread = await agent_runner.run("agent_turns:failure")
    assert response["event"]["agent_id"] == receipt["agent_id"]
    assert response["event"]["turn_id"] == receipt["turn_id"]
    assert response["event"]["status"] == "failed"
    assert "private exception details" not in str(response)
    assert agents[0]["status"] == "closed"
    assert unread == []


async def test_running_agent_stop_and_ownership(agent_runner: WorkflowRunner) -> None:
    rejected, event, agents = await agent_runner.run("agent_turns:stop_running")
    assert rejected == ["agent is busy", "unknown agent", "agent is closed"]
    assert event["event"]["status"] == "cancelled"
    assert agents[0]["status"] == "closed"


async def test_fast_worker_reports_while_other_worker_runs(
    agent_runner: WorkflowRunner,
) -> None:
    receipt, event = await agent_runner.run("agent_turns:parallel")
    assert event["event"]["agent_id"] == receipt["agent_id"]
    assert event["event"]["result"] == 1


async def test_fork_selects_delivered_child_reply(
    agent_runner: WorkflowRunner, workspace: Path
) -> None:
    original = await agent_runner.run("agent_turns:two_turns")
    execution_id = str(agent_runner.last_execution_id)
    steps = await path(agent_runner, execution_id)
    first, second = (step for step in steps if step.operation.kind == "agent.send")
    await agent_runner.accept_branch(
        branching.Branch(
            execution_id=execution_id,
            step_id=second.id,
            idempotency_key="after-first",
            action=branching.Restart(),
        )
    )
    forked = await agent_runner.resume(execution_id)
    assert forked[0] == original[0]
    assert forked[1]["event"]["result"] == 5
    assert forked[3]["turn_id"] != original[3]["turn_id"]
    history = SQLiteHistory(
        workspace / "data/executions" / execution_id / "history.sqlite3"
    )
    assert await history.get_step(second.id) == second
    assert (await history.get_step(first.id)).id == original[0]["event"]["turn_id"]
    cut = next(step for step in steps if step.operation.kind == "agent.input")
    with pytest.raises(branching.BranchConflict, match="undelivered agent turn"):
        await agent_runner.accept_branch(
            branching.Branch(
                execution_id=execution_id,
                step_id=cut.id,
                idempotency_key="mid-turn",
                action=branching.Restart(),
            )
        )


@pytest.mark.parametrize("value,status", [(4, "succeeded"), ("fail", "failed")])
async def test_suspend_after_selection_recovers_same_result(
    agent_runner: WorkflowRunner, workspace: Path, value: int | str, status: str
) -> None:
    entered = asyncio.Event()
    deliver = session.ExecutionSession._deliver

    async def pause_delivery(self, invocation, *, replay=False):
        if not replay and invocation.step.operation.kind == "agent.input":
            entered.set()
            await asyncio.Event().wait()
        return await deliver(self, invocation, replay=replay)

    with patch.object(session.ExecutionSession, "_deliver", pause_delivery):
        task = asyncio.create_task(
            agent_runner.run(
                "agent_turns:await_one",
                input={"value": value},
            )
        )
        try:
            await asyncio.wait_for(entered.wait(), 5)
            identifier = str(agent_runner.last_execution_id)
            agent_runner.request_suspend(identifier)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
    result = await asyncio.wait_for(WorkflowRunner(workspace).resume(identifier), 5)
    assert result["event"]["status"] == status
    recorded = await path(agent_runner, identifier)
    assert len([step for step in recorded if step.operation.kind == "agent.input"]) == 1


async def test_terminal_failure_does_not_replace_reply(
    agent_runner: WorkflowRunner,
) -> None:
    result, failure = await asyncio.wait_for(
        agent_runner.run("agent_turns:after_reply"), 5
    )
    assert result["event"]["result"] == 7
    assert failure["event"]["kind"] == "agent.worker.failed"
    assert "turn_id" not in failure["event"]


async def test_parked_worker_allows_parent_to_pause(
    agent_runner: WorkflowRunner,
) -> None:
    task = asyncio.create_task(agent_runner.run("agent_turns:parked"))
    try:
        async with asyncio.timeout(5):
            while True:
                try:
                    identifier = str(agent_runner.last_execution_id)
                    state = await agent_runner.execution_state(identifier)
                    if (
                        state.status == "paused"
                        and len(await path(agent_runner, identifier)) >= 4
                    ):
                        break
                except (FileNotFoundError, KeyError):
                    pass
                await asyncio.sleep(0.01)
        requests = await agent_runner.pending_inputs(
            mailbox.RequestQuery(execution_id=identifier)
        )
        (request,) = requests.requests
        await agent_runner.answer_input(
            mailbox.Answer(
                execution_id=identifier,
                request_id=request.request_id,
                response="continue",
                idempotency_key="answer",
            )
        )
        event, human = await asyncio.wait_for(task, 5)
        assert event["event"]["result"] == 1
        assert human == {"kind": "user", "message": "continue"}
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


async def _chat_after_worker(
    runner: WorkflowRunner, identifier: str
) -> tuple[mailbox.InputRequest, models.WorkflowStep]:
    async with asyncio.timeout(5):
        while True:
            try:
                steps = [
                    step
                    for step in await path(runner, identifier)
                    if step.operation.kind == "agent.input"
                ]
                page = await runner.pending_inputs(
                    mailbox.RequestQuery(execution_id=identifier)
                )
                if len(steps) == 2 and page.requests:
                    (request,) = page.requests
                    return request, steps[-1]
            except (FileNotFoundError, KeyError):
                pass
            await asyncio.sleep(0.01)


async def test_chat_ticket_survives_worker_delivery_and_restart(
    agent_runner: WorkflowRunner, workspace: Path
) -> None:
    task = asyncio.create_task(agent_runner.run("agent_turns:parked"))
    try:
        async with asyncio.timeout(5):
            while agent_runner.last_execution_id is None:
                await asyncio.sleep(0.01)
        identifier = str(agent_runner.last_execution_id)
        original, _ = await _chat_after_worker(agent_runner, identifier)
        agent_runner.request_suspend(identifier)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    runner = WorkflowRunner(workspace)
    started = asyncio.Event()
    task = asyncio.create_task(runner.resume(identifier, on_started=started.set))
    try:
        await asyncio.wait_for(started.wait(), 5)
        restored, _ = await _chat_after_worker(runner, identifier)
        assert restored.request_id == original.request_id
        await runner.answer_input(
            mailbox.Answer(
                execution_id=identifier,
                request_id=original.request_id,
                response="resumed",
                idempotency_key="answer",
            )
        )
        worker, human = await asyncio.wait_for(task, 5)
        assert worker["event"]["result"] == 1
        assert human == {"kind": "user", "message": "resumed"}
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


async def test_fork_does_not_reuse_answer_from_carried_chat_ticket(
    agent_runner: WorkflowRunner,
) -> None:
    task = asyncio.create_task(agent_runner.run("agent_turns:parked"))
    try:
        async with asyncio.timeout(5):
            while agent_runner.last_execution_id is None:
                await asyncio.sleep(0.01)
        identifier = str(agent_runner.last_execution_id)
        original, cut = await _chat_after_worker(agent_runner, identifier)
        await agent_runner.answer_input(
            mailbox.Answer(
                execution_id=identifier,
                request_id=original.request_id,
                response="old branch",
                idempotency_key="old-answer",
            )
        )
        before = await asyncio.wait_for(task, 5)
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
    await agent_runner.accept_branch(
        branching.Branch(
            execution_id=identifier,
            step_id=cut.id,
            idempotency_key="fork",
            action=branching.Restart(),
        )
    )
    task = asyncio.create_task(agent_runner.resume(identifier))
    try:
        replacement, _ = await _chat_after_worker(agent_runner, identifier)
        assert replacement.request_id != original.request_id
        await agent_runner.answer_input(
            mailbox.Answer(
                execution_id=identifier,
                request_id=replacement.request_id,
                response="new branch",
                idempotency_key="new-answer",
            )
        )
        worker, human = await asyncio.wait_for(task, 5)
        assert worker == before[0]
        assert human == {"kind": "user", "message": "new branch"}
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


async def test_concurrent_sends_to_one_agent_admit_only_one(
    agent_runner: WorkflowRunner,
) -> None:
    receipts, event, unread = await asyncio.wait_for(
        agent_runner.run("agent_turns:competing_sends"), 5
    )
    (accepted,) = [receipt for receipt in receipts if isinstance(receipt, dict)]
    assert "agent is busy" in receipts
    assert event["event"]["turn_id"] == accepted["turn_id"]
    assert event["event"]["result"] in (3, 4)
    assert unread == []
