import asyncio
import json
from pathlib import Path
from typing import Union
from unittest.mock import AsyncMock, patch

import connect
import pytest

from tests.fixtures.history import MemoryHistory
from tests.fixtures.probe import ExecutionProbe
from tests.control.test_client_commands import pending, settled
from tests.runner.test_authorization_model import tool_step
from tests.runner import test_tool_safety as safety
from tests.runner.test_usage import seed
from vectorops.runner import models, tool_authorization_store, tool_policy
from vectorops.runner.control import client, protocol
from vectorops.runner.runner import history_query, mailbox
from vectorops.runner.runner.cached_history import CachedHistory
from vectorops.runner.runner.errors import AuthorizationPersistenceError
from vectorops.runner.runner.llm import RunnerLLM
from vectorops.runner.runner.sqlite_history import SQLiteHistory
from vectorops.runner.runner.workflow import WorkflowRunner


async def approve(
    message: connect.UserMessage, *, system_prompt: str, **options: object
) -> connect.AssistantMessage:
    return safety.response(safety.token(system_prompt))


@pytest.mark.parametrize("sqlite", [False, True])
@pytest.mark.parametrize("workflow_tool", [False, True])
async def test_runner_safety_assessment_fresh_execution_and_completed_replay(
    workspace: Path, execution_probe: ExecutionProbe, sqlite: bool, workflow_tool: bool
) -> None:
    history: Union[MemoryHistory, SQLiteHistory] = (
        SQLiteHistory(workspace / "history.sqlite3") if sqlite else MemoryHistory()
    )
    runner = WorkflowRunner(workspace, history)
    project = await runner.project()
    await project.configuration.set("tools.safety.enabled", True)
    generate = AsyncMock(side_effect=approve)
    try:
        with patch.object(RunnerLLM, "generate", generate):
            result = await runner.run(
                "safety:main",
                workflow_id="root",
                input={"workflow_tool": workflow_tool},
            )
        assert connect.ToolResultMessage.model_validate(result).is_error is False
        assert execution_probe.calls == [1]
        context = execution_probe.contexts[0]
        steps = [entry async for entry in history.replay_path("root", context.step_id)]
        step = next(entry for entry in steps if entry.operation.kind == "llm.tool")
        assert step.safety_assessment is not None and step.safety_assessment.approved
        assert step.authorized is True and step.authorization_rule_id is None
        assert step.outcome.kind == "completed"
        assert context.authorized is False
        assert generate.await_count == 1
        head = context.step_id
        before = [entry async for entry in history.replay_path("root", head)]
        await project.configuration.set("tools.safety", {"enabled": False})
        with patch.object(
            RunnerLLM, "generate", side_effect=AssertionError("model during replay")
        ):
            assert await runner.run("safety:main", continue_from_step_id=head) == result
        assert execution_probe.calls == [1]
        assert [entry async for entry in history.replay_path("root", head)] == before
    finally:
        if isinstance(history, SQLiteHistory):
            await history.aclose()


@pytest.mark.parametrize("sqlite", [False, True])
@pytest.mark.parametrize("workflow_tool", [False, True])
async def test_completed_assessment_survives_interruption_before_authorization(
    workspace: Path, execution_probe: ExecutionProbe, sqlite: bool, workflow_tool: bool
) -> None:
    history: Union[MemoryHistory, SQLiteHistory] = (
        SQLiteHistory(workspace / "history.sqlite3") if sqlite else MemoryHistory()
    )
    runner = WorkflowRunner(workspace, history)
    project = await runner.project()
    await project.configuration.set("tools.safety.enabled", True)
    persisted = asyncio.Event()
    saved: list[models.WorkflowStep] = []
    original = history.update_step

    async def update(step: models.WorkflowStep) -> None:
        await original(step)
        if step.safety_assessment is not None and step.authorized is None:
            saved.append(step)
            persisted.set()
            await asyncio.Event().wait()

    generate = AsyncMock(side_effect=approve)
    try:
        with (
            patch.object(history, "update_step", update),
            patch.object(RunnerLLM, "generate", generate),
        ):
            task = asyncio.create_task(
                runner.run(
                    "safety:main",
                    workflow_id="root",
                    input={"workflow_tool": workflow_tool},
                )
            )
            try:
                await asyncio.wait_for(persisted.wait(), 5)
            finally:
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
        assert execution_probe.calls == []
        step = saved[0]
        assert step.authorized is None and step.outcome.kind == "pending"
        if isinstance(history, SQLiteHistory):
            path = history.path
            await history.aclose()
            history = SQLiteHistory(path)
        restored = await history.get_step(step.id)
        assert restored.safety_assessment == step.safety_assessment
        await project.configuration.set("tools.safety", {"enabled": False})
        restarted = WorkflowRunner(workspace, history, project=project)
        with patch.object(
            RunnerLLM, "generate", side_effect=AssertionError("assessment repeated")
        ):
            result = await restarted.run("safety:main", continue_from_step_id=step.id)
        assert connect.ToolResultMessage.model_validate(result).is_error is False
        assert execution_probe.calls == [1]
        assert (
            await history.get_step(step.id)
        ).safety_assessment == step.safety_assessment
        assert generate.await_count == 1
    finally:
        if isinstance(history, SQLiteHistory):
            await history.aclose()


async def test_invalid_reply_is_visible_in_step_event_and_persisted_history(
    workspace: Path, execution_probe: ExecutionProbe
) -> None:
    raw_reply = '  "ASK"\n'
    with patch.object(
        RunnerLLM, "generate", AsyncMock(return_value=safety.response(raw_reply))
    ) as generate:
        async with client.embedded(workspace) as connection:
            await connection.set_configuration(
                "tools.safety", {"enabled": True, "record_reply": True}, permanent=True
            )
            await connection.subscribe()
            accepted = await connection.start(
                protocol.Start(reference="safety:main", idempotency_key="start")
            )
            async with asyncio.timeout(5):
                while True:
                    packet = await connection.next_event()
                    step = packet.event.get("step")
                    if isinstance(step, dict) and "safety_assessment" in step:
                        break
            assert step["safety_assessment"]["reviewer_reply"] == {
                "text_blocks": [raw_reply],
                "truncated": False,
            }
            await settled(connection, accepted.execution_id)
    generate.assert_awaited_once()
    async with client.embedded(workspace) as connection:
        page = await connection.history(
            history_query.HistoryQuery(execution_id=accepted.execution_id)
        )
    saved = next(item.step for item in page.items if item.step.id == step["id"])
    assert (
        saved.safety_assessment
        == models.WorkflowStep.model_validate(step).safety_assessment
    )
    assert saved.safety_assessment is not None
    assert saved.safety_assessment.diagnostic == "invalid_text"
    assert not saved.safety_assessment.approved
    assert saved.outcome.kind == "completed"
    result = connect.ToolResultMessage.model_validate(saved.outcome.result)
    assert result.is_error
    assert raw_reply.strip() not in result.content[0].text
    assert execution_probe.calls == []


@pytest.mark.parametrize("human_approves", [True, False])
async def test_model_abstention_and_pending_human_confirmation_survive_restart(
    workspace: Path, execution_probe: ExecutionProbe, human_approves: bool
) -> None:
    generate = AsyncMock(return_value=safety.response("ASK"))
    with patch.object(RunnerLLM, "generate", generate):
        async with client.embedded(workspace) as connection:
            await connection.set_configuration(
                "tools.safety.enabled", True, permanent=True
            )
            accepted = await connection.start(
                protocol.Start(reference="safety:main", idempotency_key="start")
            )
            request = await pending(connection, accepted.execution_id)
            page = await connection.history(
                history_query.HistoryQuery(execution_id=accepted.execution_id)
            )
            tool = next(
                item.step
                for item in page.items
                if item.step.operation.kind == "llm.tool"
            )
            assert (
                tool.safety_assessment is not None
                and not tool.safety_assessment.approved
            )
            assert tool.safety_assessment.diagnostic == "confirmation_required"
            assert tool.authorized is None
            assert execution_probe.calls == []
        assert generate.await_count == 1
    with patch.object(
        RunnerLLM,
        "generate",
        side_effect=AssertionError("model during pending approval"),
    ):
        async with client.embedded(workspace) as connection:
            restored = await pending(connection, accepted.execution_id)
            assert restored.request_id == request.request_id
            await connection.set_configuration("tools.safety.prompt", "Changed policy")
            await connection.answer_input(
                mailbox.Answer(
                    execution_id=accepted.execution_id,
                    request_id=request.request_id,
                    response={"decision": "approve" if human_approves else "deny"},
                    idempotency_key="human",
                )
            )
            await settled(connection, accepted.execution_id)
            page = await connection.history(
                history_query.HistoryQuery(execution_id=accepted.execution_id)
            )
            tool = next(
                item.step
                for item in page.items
                if item.step.operation.kind == "llm.tool"
            )
            assert (
                tool.safety_assessment is not None
                and not tool.safety_assessment.approved
            )
            assert tool.safety_assessment.diagnostic == "confirmation_required"
            assert tool.outcome.kind == "completed"
            result = connect.ToolResultMessage.model_validate(tool.outcome.result)
            assert result.is_error is not human_approves
            assert execution_probe.calls == ([1] if human_approves else [])


async def test_failed_assessment_write_prevents_tool_execution(
    runner: WorkflowRunner, history: MemoryHistory, execution_probe: ExecutionProbe
) -> None:
    project = await runner.project()
    await project.configuration.set("tools.safety.enabled", True)
    original = history.update_step

    async def update(step: models.WorkflowStep) -> None:
        if step.safety_assessment is not None:
            raise OSError("assessment write failed")
        await original(step)

    with (
        patch.object(history, "update_step", update),
        patch.object(RunnerLLM, "generate", side_effect=approve),
    ):
        with pytest.raises(AuthorizationPersistenceError):
            await runner.run("safety:main", workflow_id="root")
    assert execution_probe.calls == []


@pytest.mark.parametrize("workflow_tool", [False, True])
async def test_explicit_safety_block_cannot_reach_tool_or_prompt(
    runner: WorkflowRunner,
    execution_probe: ExecutionProbe,
    workflow_tool: bool,
) -> None:
    project = await runner.project()
    await project.configuration.set("tools.approval.approve_all", True)
    await project.configuration.set("tools.safety.enabled", True)
    with patch.object(
        RunnerLLM, "generate", AsyncMock(return_value=safety.response("UNSAFE"))
    ) as generate:
        result = await runner.run("safety:main", input={"workflow_tool": workflow_tool})
    message = connect.ToolResultMessage.model_validate(result)
    assert message.is_error and "blocked by safety" in message.content[0].text
    assert execution_probe.calls == []
    generate.assert_awaited_once()


@pytest.mark.parametrize("listing", [False, True])
@pytest.mark.parametrize("swap", [False, True])
async def test_model_approved_file_tools_enforce_scope_at_open(
    workspace: Path,
    tmp_path: Path,
    listing: bool,
    swap: bool,
) -> None:
    target = tmp_path / "target"
    target.mkdir()
    name = "docs" if listing else "README.md"
    path = target / name
    neighbor = tmp_path / "outside"
    if listing:
        path.mkdir()
        (path / "example.md").touch()
        neighbor.mkdir()
        (neighbor / "outside-example.md").touch()
    else:
        path.write_text("inside fixture")
        neighbor.write_text("outside fixture")
    (workspace / "config.toml").write_text(
        f"[environment]\nkind = 'local'\nbase_project_path = {json.dumps(str(target))}\n"
    )
    runner = WorkflowRunner(workspace, MemoryHistory())
    project = await runner.project()
    await project.configuration.set("tools.safety.enabled", True)

    async def review(
        message: connect.UserMessage, *, system_prompt: str, **options: object
    ) -> connect.AssistantMessage:
        assert '"capability": "project_read"' in system_prompt
        assert str(target) not in system_prompt
        if swap:
            path.rename(target / "original")
            path.symlink_to(neighbor)
        return await approve(message, system_prompt=system_prompt, **options)

    with patch.object(RunnerLLM, "generate", AsyncMock(side_effect=review)) as generate:
        result = await runner.run(
            "safety:read", input={"path": name, "listing": listing}
        )
    message = connect.ToolResultMessage.model_validate(result)
    assert message.is_error is swap
    assert "outside fixture" not in message.model_dump_json()
    assert "outside-example.md" not in message.model_dump_json()
    generate.assert_awaited_once()


@pytest.mark.parametrize("revoke", [False, True])
async def test_rule_first_result_survives_restart_and_live_denial(
    workspace: Path, tmp_path: Path, revoke: bool
) -> None:
    target = tmp_path / "target"
    target.mkdir()
    (target / "README.md").write_text("inside fixture")
    (workspace / "config.toml").write_text(
        f"[environment]\nkind = 'local'\nbase_project_path = {json.dumps(str(target))}\n"
    )
    path = workspace / "history.sqlite3"
    saved: list[models.WorkflowStep] = []
    authorized = asyncio.Event()
    history = SQLiteHistory(path)
    runner = WorkflowRunner(workspace, history)
    project = await runner.project()
    await project.configuration.set(
        "tools.safety", {"enabled": True, "mode": "rule_first"}
    )
    original = history.update_step

    async def interrupt(step: models.WorkflowStep) -> None:
        await original(step)
        if (
            step.authorized is True
            and step.safety_assessment is not None
            and step.outcome.kind == "pending"
        ):
            saved.append(step)
            authorized.set()
            await asyncio.Event().wait()

    initial = AsyncMock(
        return_value=safety.response(
            '{"outcome":"allow","risk":"low","reason":"bounded_effect"}'
        )
    )
    try:
        with (
            patch.object(history, "update_step", interrupt),
            patch.object(RunnerLLM, "generate", initial),
        ):
            task = asyncio.create_task(
                runner.run(
                    "safety:read", workflow_id="root", input={"path": "README.md"}
                )
            )
            try:
                await asyncio.wait_for(authorized.wait(), 5)
            finally:
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
    finally:
        await history.aclose()

    initial.assert_awaited_once()
    assert (
        saved[0].safety_assessment is not None
        and saved[0].safety_assessment.mode == "rule_first"
    )
    await project.configuration.set("tools.safety.enabled", False)
    history = SQLiteHistory(path)
    try:
        if revoke:
            await tool_authorization_store.WorkspaceRules(project.database).save(
                tool_policy.RuleInput(tool_name="read_file", decision="deny")
            )
        restarted = WorkflowRunner(workspace, history, project=project)
        with patch.object(
            RunnerLLM, "generate", side_effect=AssertionError("unexpected reassessment")
        ) as generate:
            result = await restarted.run(
                "safety:read", continue_from_step_id=saved[0].id
            )
            assert connect.ToolResultMessage.model_validate(result).is_error is revoke
            assert ("inside fixture" in json.dumps(result)) is not revoke
            assert (
                await restarted.run("safety:read", continue_from_step_id=saved[0].id)
                == result
            )
            generate.assert_not_awaited()
    finally:
        await history.aclose()


@pytest.mark.parametrize("change", ["none", "deny", "revoke"])
async def test_delegated_approval_rechecks_live_policy_on_restart(
    workspace: Path, execution_probe: ExecutionProbe, change: str
) -> None:
    path = workspace / "history.sqlite3"
    history = SQLiteHistory(path)
    runner = WorkflowRunner(workspace, history)
    project = await runner.project()
    settings = {
        "enabled": True,
        "mode": "rule_first",
        "send_tool_arguments": True,
        "delegate_tools": ["inspect"],
    }
    await project.configuration.set("tools.safety", settings)
    saved: list[models.WorkflowStep] = []
    authorized = asyncio.Event()
    original = history.update_step

    async def interrupt(step: models.WorkflowStep) -> None:
        await original(step)
        if (
            step.authorized is True
            and step.safety_assessment is not None
            and step.outcome.kind == "pending"
        ):
            saved.append(step)
            authorized.set()
            await asyncio.Event().wait()

    verdict = safety.response(
        '{"outcome":"allow","risk":"low","reason":"bounded_effect"}'
    )
    try:
        with (
            patch.object(history, "update_step", interrupt),
            patch.object(
                RunnerLLM, "generate", AsyncMock(return_value=verdict)
            ) as generate,
        ):
            task = asyncio.create_task(runner.run("safety:main", workflow_id="root"))
            try:
                await asyncio.wait_for(authorized.wait(), 5)
            finally:
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
            generate.assert_awaited_once()
        assert (
            saved[0].safety_assessment is not None
            and saved[0].safety_assessment.delegated
        )
        assert execution_probe.calls == []
    finally:
        await history.aclose()

    if change == "deny":
        await tool_authorization_store.WorkspaceRules(project.database).save(
            tool_policy.RuleInput(tool_name="inspect", decision="deny")
        )
    elif change == "revoke":
        await project.configuration.set(
            "tools.safety", {**settings, "delegate_tools": []}
        )
    history = SQLiteHistory(path)
    try:
        restarted = WorkflowRunner(workspace, history, project=project)
        with patch.object(
            RunnerLLM, "generate", side_effect=AssertionError("unexpected reassessment")
        ) as generate:
            result = await restarted.run(
                "safety:main", continue_from_step_id=saved[0].id
            )
            assert connect.ToolResultMessage.model_validate(result).is_error is (
                change != "none"
            )
            assert (
                await restarted.run("safety:main", continue_from_step_id=saved[0].id)
                == result
            )
            generate.assert_not_awaited()
        assert execution_probe.calls == ([1] if change == "none" else [])
    finally:
        await history.aclose()


@pytest.mark.parametrize("approved", [True, False])
async def test_assessment_sqlite_cache_durability_and_monotonicity(
    tmp_path: Path, approved: bool
) -> None:
    database = SQLiteHistory(tmp_path / "history.sqlite3")
    step = tool_step()
    try:
        async with CachedHistory(database, flush_interval=60) as cache:
            await cache.save_workflow(
                models.Workflow(id="root", definition_ref="test:main")
            )
            await cache.append_step(step)
            assessed = step.assess_safety(safety.assessment(approved))
            await cache.update_step(assessed)
            reader = SQLiteHistory(database.path)
            try:
                assert (
                    await reader.get_step(step.id)
                ).safety_assessment == assessed.safety_assessment
            finally:
                await reader.aclose()
            with pytest.raises(ValueError, match="removed"):
                await cache.update_step(step)
            with pytest.raises(ValueError, match="removed"):
                await database.update_step(step)
            changed = assessed.model_copy(
                update={"safety_assessment": safety.assessment(not approved)}
            )
            with pytest.raises(ValueError, match="unassessed pending"):
                await cache.update_step(changed)
            await cache.update_step(assessed.authorize())
            await cache.update_step(
                assessed.authorize().model_copy(
                    update={"outcome": models.StepCompleted(result="done")}
                )
            )
            assert (
                await database.get_step(step.id)
            ).safety_assessment == assessed.safety_assessment
    finally:
        await database.aclose()


async def test_assessment_updates_keep_summary_projection_consistent(
    tmp_path: Path,
) -> None:
    runner = WorkflowRunner(tmp_path)
    project = await runner.project()
    history = SQLiteHistory(
        project.data_path / "executions/execution/history.sqlite3",
        summary_store=project.summaries,
    )
    try:
        await seed(history)
        step = tool_step()
        await history.append_step(step)
        before = await history.execution_summary()
        await history.update_step(step.assess_safety(safety.assessment(False)))
        assert await history.execution_summary() == before
        assert await project.summaries.get("execution") == before
    finally:
        await history.aclose()
