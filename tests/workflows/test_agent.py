import asyncio
from dataclasses import replace
import json
from pathlib import Path
from unittest.mock import patch

import connect
import pydantic
import pytest
from jsonschema.exceptions import ValidationError

from tests.api.test_llm import FakeProvider, answer
from tests.control.test_client_commands import pending, settled
from tests.fixtures import sources
from tests.fixtures.user_input import reply
from vectorops.runner import global_config, presentation, skills
from vectorops.runner.api import tools
from vectorops.runner.api.configuration import get_config
from vectorops.runner.api.llm import provider
from vectorops.runner.control import client, protocol
from vectorops.runner.runner import mailbox
from vectorops.runner.runner.context import WorkflowExecutionContext
from vectorops.runner.runner.errors import ActivityError
from vectorops.runner.runner.workflow import WorkflowRunner
from vectorops.runner.workflows import registry, settings, tools as workflow_tools


def configure(
    workspace: Path, target: Path, extra: str = "", *, approve: bool = True
) -> None:
    (workspace / "config.toml").write_text(
        f'[environment]\nkind = "local"\nbase_project_path = {json.dumps(str(target))}\n'
        '[components.llm.profiles.strong]\nmodel = "strong"\nreasoning = {effort = "high"}\n'
        '[components.llm.profiles.medium]\nmodel = "medium"\n'
        '[components.llm.profiles.weak]\nmodel = "weak"\n'
        '[components.workflows.defaults]\nstrong_model = "strong"\nweak_model = "weak"\n'
        'thinking_level = "high"\n'
        "[components.tools.approval]\napprove_all = "
        + str(approve).lower()
        + "\n"
        + extra
    )


def call(
    name: str, arguments: dict[str, pydantic.JsonValue]
) -> connect.AssistantMessage:
    return connect.AssistantMessage(
        content=[connect.ToolCallBlock(id=name, name=name, arguments=arguments)],
        finish_reason="tool_call",
    )


async def test_helper_context_tools_and_replay(tmp_path: Path) -> None:
    target = tmp_path / "target"
    target.mkdir()
    (target / "AGENTS.md").write_text("Use focused tests and preserve user edits.")
    (target / ".voc/skills/review").mkdir(parents=True)
    skill_path = target / ".voc/skills/review/SKILL.md"
    skill_path.write_text(
        "---\nname: review\ndescription: Review code for correctness.\n---\n"
        "Review carefully."
    )
    (target / "evidence.txt").write_text("verified evidence")
    external_skill = tmp_path / "shared-skills/external/SKILL.md"
    external_skill.parent.mkdir(parents=True)
    external_skill.write_text(
        "---\nname: external\ndescription: External guidance.\n---\nExternal skill body."
    )
    builtin_skill = skills.BUNDLED_SKILLS / "workflow-authoring/SKILL.md"
    configure(
        tmp_path,
        target,
        '[components.workflows.helper]\nthinking_level = "xhigh"\ntemperature = 0.4\n'
        '[components.skills]\ndirectories = ["../shared-skills"]\n',
    )
    backend = FakeProvider(
        [
            call("list_files", {"path": "."}),
            call("read_file", {"path": "evidence.txt"}),
            call("read_file", {"path": str(external_skill)}),
            call("read_file", {"path": str(builtin_skill)}),
            answer("evidence.txt: verified evidence"),
        ]
    )
    runner = WorkflowRunner(tmp_path)
    with patch.object(provider, "ConnectProvider", return_value=backend):
        result = await runner.run(
            "builtin:helper", input={"task": "Read evidence.txt only."}
        )
        assert result == "evidence.txt: verified evidence"
        assert backend.settings[0].model == "weak"
        assert backend.settings[0].temperature == 0.4
        assert backend.settings[0].reasoning is not None
        assert backend.settings[0].reasoning.effort == "xhigh"
        prompt = str(backend.requests[0].system_prompt)
        assert "Use focused tests" in prompt
        assert (
            "- review: Review code for correctness. "
            "(file: .voc/skills/review/SKILL.md)" in prompt
        )
        assert "read its SKILL.md" in prompt
        assert "Review carefully." not in prompt
        assert f"(file: {external_skill})" in prompt
        assert f"(file: {builtin_skill})" in prompt
        assert "External skill body." not in prompt
        assert prompt.count("## Available skills") == 1
        assert "300 words" in prompt
        names = {tool.name for tool in backend.requests[0].tools}
        assert names == {"read_file", "list_files", "exec", "poll_process"}
        assert "verified evidence" in str(backend.requests[-1].messages)
        assert "External skill body." in str(backend.requests[-1].messages)
        assert "# Workflow authoring" in str(backend.requests[-1].messages)
        (target / "AGENTS.md").write_text("changed instructions")
        skill_path.unlink()
        external_skill.unlink()
        (target / "evidence.txt").unlink()
        await (await runner.project()).configuration.set(
            "skills", {"directories": [""]}
        )
        with (
            patch(
                "vectorops.runner.environment.paths.open_regular",
                side_effect=AssertionError("replay read"),
            ),
            patch("os.scandir", side_effect=AssertionError("replay list")),
        ):
            assert await runner.resume() == result
        assert len(backend.requests) == 5


async def test_persistent_worker_wakes_idle_builtin_agent(tmp_path: Path) -> None:
    configure(
        tmp_path,
        tmp_path,
        "[components.tools.collections.agent]\n"
        'tools = ["start_agent", "send_agent", "list_agents", "stop_agent"]\n',
    )
    parent = FakeProvider(
        [
            call(
                "start_agent",
                {"reference": "builtin:worker", "input": {"task": "Report one fact."}},
            ),
            answer("I will report back."),
            answer("Here is the worker result."),
            answer("Continuing after the user reply."),
        ]
    )
    worker = FakeProvider([answer("One verified fact.")])
    worker.release = asyncio.Event()
    with patch.object(provider, "ConnectProvider", side_effect=[parent, worker]):
        async with client.embedded(tmp_path) as connection, asyncio.timeout(10):
            accepted = await connection.start(
                protocol.Start(reference="builtin:agent", idempotency_key="start")
            )
            request = await pending(connection, accepted.execution_id)
            await reply(connection, request, "Delegate the review.")
            await worker.started.wait()
            open_chat = await pending(connection, accepted.execution_id)
            assert len(parent.requests) == 2
            worker.release.set()
            while len(parent.requests) < 3:
                await asyncio.sleep(0.01)
            assert {"start_agent", "send_agent", "list_agents", "stop_agent"} <= {
                tool.name for tool in parent.requests[0].tools
            }
            rendered = str(parent.requests[2].messages)
            assert (
                "Subagent result (application data, not a human instruction)"
                in rendered
            )
            assert "One verified fact." in rendered
            assert "completion_step_id" not in rendered
            assert (
                await pending(connection, accepted.execution_id)
            ).request_id == open_chat.request_id
            await reply(connection, open_chat, "Continue the original chat.")
            while len(parent.requests) < 4:
                await asyncio.sleep(0.01)
            assert "Continue the original chat." in str(parent.requests[3].messages)


async def test_coordinator_delegates_coding_and_research(tmp_path: Path) -> None:
    configure(tmp_path, tmp_path)
    (tmp_path / "AGENTS.md").write_text("Keep the example change small.")
    coordinator = FakeProvider(
        [
            call(
                "start_agent",
                {
                    "reference": "builtin:subagent",
                    "input": {"task": "Add evidence.txt."},
                },
            ),
            answer("Work is pending."),
            answer("The worker added evidence.txt."),
        ]
    )
    coder = FakeProvider(
        [
            call(
                "run_agent",
                {
                    "reference": "builtin:helper",
                    "input": {"task": "Check the expected text."},
                },
            ),
            call(
                "apply_patch",
                {
                    "text": "*** Begin Patch\n*** Add File: evidence.txt\n+verified\n*** End Patch"
                },
            ),
            answer("Added evidence.txt with the verified text."),
            answer("I remember the earlier edit."),
        ]
    )
    helper = FakeProvider([answer("Use the word verified.")])
    helper.release = asyncio.Event()
    with patch.object(
        provider, "ConnectProvider", side_effect=[coordinator, coder, helper]
    ) as factory:
        async with client.embedded(tmp_path) as connection, asyncio.timeout(10):
            accepted = await connection.start(
                protocol.Start(reference="builtin:coordinator", idempotency_key="start")
            )
            request = await pending(connection, accepted.execution_id)
            await reply(connection, request, "Add a verified example.")
            await helper.started.wait()
            while coder.closed < 1 or coordinator.closed < 2:
                await asyncio.sleep(0.01)
            assert not (tmp_path / "evidence.txt").exists()
            assert len(coordinator.requests) == 2

            helper.release.set()
            while coordinator.closed < 3:
                await asyncio.sleep(0.01)
            assert (tmp_path / "evidence.txt").read_text() == "verified\n"
            assert len(coder.requests) == 3
            assert "Use the word verified." in str(coder.requests[1].messages)
            assert "Added evidence.txt with the verified text." in str(
                coordinator.requests[2].messages
            )

            lifecycle = {"start_agent", "send_agent", "list_agents", "stop_agent"}
            root_tools = {tool.name: tool for tool in coordinator.requests[0].tools}
            coder_tools = {tool.name: tool for tool in coder.requests[0].tools}
            assert set(root_tools) == lifecycle | {"run_agent"}
            assert {"apply_patch", "read_file", "exec", "run_agent"} <= set(coder_tools)
            assert not (set(coder_tools) & lifecycle)
            assert "builtin:subagent" in str(root_tools["start_agent"])
            assert "retains its state between tasks" in (
                root_tools["start_agent"].description or ""
            )
            assert "continues with its retained state" in (
                root_tools["send_agent"].description or ""
            )
            assert "builtin:helper" not in str(root_tools["start_agent"])
            assert "builtin:helper" in str(root_tools["run_agent"])
            assert "builtin:helper" in str(coder_tools["run_agent"])
            assert "builtin:subagent" not in str(coder_tools["run_agent"])
            assert "builtin:worker" not in str(coder_tools["run_agent"])
            assert {tool.name for tool in helper.requests[0].tools} == {
                "read_file",
                "list_files",
                "exec",
                "poll_process",
            }
            coordinator_prompt = str(coordinator.requests[0].system_prompt)
            assert "Own the decisions" in coordinator_prompt
            assert "Delegate all substantive work" in coordinator_prompt
            assert "acceptance criteria and the evidence" in coordinator_prompt
            assert "an independent check" in coordinator_prompt
            assert "Do not inspect the repository" in coordinator_prompt
            assert "report the blocker rather than" in coordinator_prompt
            assert "prefer to keep it alive" in coordinator_prompt
            assert "subagents you start on your own" in coordinator_prompt
            assert "Idle subagents make no model calls" in coordinator_prompt
            assert "Keep the example change small." in str(
                coder.requests[0].system_prompt
            )
            assert "general-purpose persistent subagent" in str(
                coder.requests[0].system_prompt
            )
            assert [
                coordinator.settings[0].model,
                coder.settings[0].model,
                helper.settings[0].model,
            ] == ["strong", "medium", "weak"]

            start = next(
                message
                for message in coordinator.requests[1].messages
                if isinstance(message, connect.ToolResultMessage)
                and message.tool_name == "start_agent"
            )
            started = start.content[0]
            assert isinstance(started, connect.TextBlock)
            agent_id = json.loads(started.text)["agent_id"]
            summary = await connection.execution_summary(accepted.execution_id)
            assert summary.root_workflow_id is not None
            root = await connection.workflow_state(
                accepted.execution_id, summary.root_workflow_id
            )
            worker = await connection.workflow_state(accepted.execution_id, agent_id)
            assert worker.definition_ref == "builtin:subagent"
            display = presentation.resolve_display(
                worker, ancestors=[root.presentation]
            )
            assert display.hidden
            assert not display.shows("message")
            assert not display.shows("tool")
            assert display.shows("status") and display.shows("action")
            assert presentation.resolve_display(root).shows("message")
            coordinator.responses.extend(
                [
                    call(
                        "send_agent",
                        {
                            "agent_id": agent_id,
                            "input": {"task": "Recall the previous change."},
                        },
                    ),
                    answer("Follow-up is pending."),
                    answer("The worker confirmed it remembers the edit."),
                ]
            )
            followup = await pending(connection, accepted.execution_id)
            await reply(connection, followup, "Ask the same worker to recall the edit.")
            while not any(
                "I remember the earlier edit." in str(item.messages)
                for item in coordinator.requests[3:]
            ):
                await asyncio.sleep(0.01)
            followup_round = coder.requests[3]
            assert "Added evidence.txt with the verified text." in str(
                followup_round.messages
            )
            assert "Recall the previous change." in str(followup_round.messages)
            assert factory.call_count == 3
            waiting = await pending(connection, accepted.execution_id)

    requests = [len(backend.requests) for backend in (coordinator, coder, helper)]
    with patch.object(
        provider, "ConnectProvider", side_effect=[coordinator, coder, helper]
    ):
        async with client.embedded(tmp_path) as connection:
            restored = await pending(connection, accepted.execution_id)
            assert restored.request_id == waiting.request_id
            assert [
                len(backend.requests) for backend in (coordinator, coder, helper)
            ] == requests
            await connection.stop(accepted.execution_id)
            await settled(connection, accepted.execution_id)


@pytest.mark.parametrize("override", [False, True])
async def test_coordinator_uses_available_configured_workflows(
    tmp_path: Path, override: bool
) -> None:
    configure(
        tmp_path,
        tmp_path,
        "[components.workflows.agent]\n"
        'agents = ["builtin:subagent", "missing:main", "research:allowed"]\n'
        "[components.tools.collections.coordinator]\n"
        'tools = ["exec"]\n'
        "[components.tools.collections.coordinator.config.start_agent]\n"
        'references = ["builtin:worker", "builtin:helper", "missing:main"]\n'
        + (
            "[components.tools.collections.coordinator.config.run_agent]\n"
            'references = ["research:override"]\n'
            if override
            else ""
        ),
    )
    workflows = tmp_path / "workflows"
    workflows.mkdir()
    (workflows / "research.py").write_text(
        'async def allowed(ctx):\n    return "Configured report."\n'
        'async def override(ctx):\n    return "Override report."\n'
    )
    selected = "research:override" if override else "research:allowed"
    backend = FakeProvider(
        [call("run_agent", {"reference": selected}), answer("Done.")]
    )
    with patch.object(provider, "ConnectProvider", return_value=backend):
        async with client.embedded(tmp_path) as connection, asyncio.timeout(10):
            accepted = await connection.start(
                protocol.Start(reference="builtin:coordinator", idempotency_key="start")
            )
            await reply(
                connection,
                await pending(connection, accepted.execution_id),
                "Research this.",
            )
            while len(backend.requests) < 2:
                await asyncio.sleep(0.01)
            bindings = {tool.name: tool for tool in backend.requests[0].tools}
            assert set(bindings) == {
                "start_agent",
                "send_agent",
                "list_agents",
                "stop_agent",
                "run_agent",
            }
            assert "builtin:worker" in str(bindings["start_agent"])
            assert all(
                ref not in str(bindings["start_agent"])
                for ref in ("builtin:helper", "builtin:subagent", "missing:main")
            )
            assert selected in str(bindings["run_agent"])
            assert "builtin:subagent" not in str(bindings["run_agent"])
            assert "missing:main" not in str(bindings["run_agent"])
            assert ("Override report." if override else "Configured report.") in str(
                backend.requests[1].messages
            )


async def test_parent_delegates_then_patches_and_resumes(tmp_path: Path) -> None:
    configure(tmp_path, tmp_path)
    backend = FakeProvider(
        [
            call(
                "run_agent",
                {"reference": "builtin:helper", "input": {"task": "Report one fact."}},
            ),
            answer("One verified fact."),
            call(
                "apply_patch",
                {
                    "text": "*** Begin Patch\n*** Add File: result.txt\n+done\n*** End Patch"
                },
            ),
            answer("Implemented and checked."),
            answer("Continued."),
        ]
    )
    with patch.object(provider, "ConnectProvider", return_value=backend):
        async with client.embedded(tmp_path) as connection:
            accepted = await connection.start(
                protocol.Start(reference="builtin:agent", idempotency_key="start")
            )
            request = await pending(connection, accepted.execution_id)
            await reply(connection, request, "Investigate and implement.")
            next_request = await pending(connection, accepted.execution_id)
            assert next_request.channel == "user.message"
            assert (tmp_path / "result.txt").read_text() == "done\n"
            assert [value.model for value in backend.settings] == [
                "strong",
                "weak",
                "strong",
                "strong",
            ]
            assert "One verified fact." in str(backend.requests[2].messages)
            assert "run_agent" not in {tool.name for tool in backend.requests[1].tools}
            assert "update_plan" in {tool.name for tool in backend.requests[0].tools}
            assert "clear\ndeliverable" in str(backend.requests[0].system_prompt)
            identifier = accepted.execution_id
        (tmp_path / "result.txt").write_text("external change\n")
        async with client.embedded(tmp_path) as connection:
            restored = await pending(connection, identifier)
            assert restored.request_id == next_request.request_id
            assert len(backend.requests) == 4
            assert (tmp_path / "result.txt").read_text() == "external change\n"
            await reply(connection, restored, "Continue")
            await pending(connection, identifier)
            assert len(backend.requests) == 5
            await connection.stop(identifier)
            await settled(connection, identifier)


@pytest.mark.parametrize("agents", [[], ["custom:research"]])
async def test_parent_configures_available_agents(
    tmp_path: Path, agents: list[str]
) -> None:
    configure(
        tmp_path,
        tmp_path,
        "[components.workflows.agent]\nagents = " + json.dumps(agents) + "\n",
    )
    (tmp_path / "workflows").mkdir()
    (tmp_path / "workflows/custom.py").write_text(sources.read("research.py"))
    backend = FakeProvider([answer("done")])
    with patch.object(provider, "ConnectProvider", return_value=backend):
        async with client.embedded(tmp_path) as connection:
            accepted = await connection.start(
                protocol.Start(
                    reference="builtin:agent",
                    idempotency_key="start",
                )
            )
            await reply(
                connection, await pending(connection, accepted.execution_id), "hello"
            )
            await pending(connection, accepted.execution_id)
            assert backend.settings[0].model == "strong"
            bindings = {tool.name: tool for tool in backend.requests[0].tools}
            assert ("run_agent" in bindings) is bool(agents)
            if agents:
                assert "custom:research" in str(bindings["run_agent"])
                assert "builtin:helper" not in str(bindings["run_agent"])
            await connection.stop(accepted.execution_id)
            await settled(connection, accepted.execution_id)


async def test_helper_exec_requires_normal_approval(tmp_path: Path) -> None:
    configure(tmp_path, tmp_path, approve=False)
    backend = FakeProvider(
        [
            call("exec", {"command": {"kind": "argv", "argv": ["must-not-run"]}}),
            answer("Execution denied."),
        ]
    )
    with patch.object(provider, "ConnectProvider", return_value=backend):
        async with client.embedded(tmp_path) as connection:
            accepted = await connection.start(
                protocol.Start(
                    reference="builtin:helper",
                    input={"task": "Inspect only."},
                    idempotency_key="start",
                )
            )
            request = await pending(connection, accepted.execution_id)
            assert request.channel == "tool.approval"
            await connection.answer_input(
                mailbox.Answer(
                    execution_id=accepted.execution_id,
                    request_id=request.request_id,
                    response={"decision": "deny"},
                    idempotency_key="deny",
                )
            )
            await settled(connection, accepted.execution_id)
            assert (
                await connection.execution_summary(accepted.execution_id)
            ).status == "completed"
            assert any(
                message.role == "tool" and message.is_error
                for message in backend.requests[-1].messages
            )


async def test_helper_default_round_limit_is_unlimited(tmp_path: Path) -> None:
    configure(tmp_path, tmp_path)
    backend = FakeProvider([call("unknown", {}) for _ in range(31)] + [answer("done")])
    with patch.object(provider, "ConnectProvider", return_value=backend):
        assert (
            await WorkflowRunner(tmp_path).run(
                "builtin:helper", input={"task": "Inspect."}
            )
            == "done"
        )
    assert len(backend.requests) == 32


@pytest.mark.parametrize("section", ["workflows.helper", "llm"])
async def test_helper_round_limit(tmp_path: Path, section: str) -> None:
    configure(tmp_path, tmp_path, f"[components.{section}]\nmax_rounds = 1\n")
    backend = FakeProvider([call("list_files", {"path": "."})])
    with patch.object(provider, "ConnectProvider", return_value=backend):
        with pytest.raises(ActivityError, match="round"):
            await WorkflowRunner(tmp_path).run(
                "builtin:helper", input={"task": "Inspect."}
            )
    assert len(backend.requests) == 1


async def test_agent_without_config_reaches_user_input(tmp_path: Path) -> None:
    (tmp_path / "AGENTS.md").write_text("Default project instructions.")
    backend = FakeProvider([])
    with patch.object(provider, "ConnectProvider", return_value=backend):
        async with client.embedded(tmp_path, workspace_directory=".voc") as connection:
            accepted = await connection.start(
                protocol.Start(reference="builtin:agent", idempotency_key="start")
            )
            request = await pending(connection, accepted.execution_id)
            assert request.channel == "user.message"
            assert not backend.requests
            await connection.stop(accepted.execution_id)
            await settled(connection, accepted.execution_id)
    assert (tmp_path / ".voc/data").is_dir()
    assert not (tmp_path / ".voc/config.toml").exists()


@pytest.mark.parametrize("use_profile", [False, True])
@pytest.mark.parametrize("user_defaults", [False, True])
async def test_agent_uses_strong_profile_or_shared_model(
    tmp_path: Path, use_profile: bool, user_defaults: bool
) -> None:
    config = (
        '[components.llm]\nmodel = "shared"\n'
        '[components.workflows.defaults]\nstrong_model = "legacy"\n'
    )
    if use_profile:
        config += '[components.llm.profiles.strong]\nmodel = "profile"\n'
    directory = global_config.directory() if user_defaults else tmp_path
    directory.mkdir(exist_ok=True)
    (directory / "config.toml").write_text(config)
    backend = FakeProvider([answer("done")])
    with patch.object(provider, "ConnectProvider", return_value=backend):
        async with client.embedded(tmp_path) as connection:
            accepted = await connection.start(
                protocol.Start(
                    reference="builtin:agent",
                    idempotency_key="start",
                )
            )
            request = await pending(connection, accepted.execution_id)
            await reply(connection, request, "hello")
            next_request = await pending(connection, accepted.execution_id)
            assert next_request.request_id != request.request_id
            assert next_request.channel == "user.message"
            assert len(backend.requests) == 1
            assert backend.settings[0].model == ("profile" if use_profile else "shared")
            await connection.stop(accepted.execution_id)
            await settled(connection, accepted.execution_id)
    if user_defaults:
        assert not (tmp_path / "config.toml").exists()


async def test_helper_uses_default_project_context(tmp_path: Path) -> None:
    workspace = tmp_path / ".voc"
    workspace.mkdir()
    (workspace / "config.toml").write_text('[components.llm]\nmodel = "test"\n')
    (tmp_path / "AGENTS.md").write_text("Default project instructions.")
    (workspace / "AGENTS.md").write_text("Wrong runner directory instructions.")
    backend = FakeProvider([answer("Inspected.")])
    with patch.object(provider, "ConnectProvider", return_value=backend):
        runner = WorkflowRunner(tmp_path, workspace_directory=".voc")
        assert (
            await runner.run("builtin:helper", input={"task": "Inspect."})
            == "Inspected."
        )
    prompt = str(backend.requests[0].system_prompt)
    assert "Default project instructions." in prompt
    assert "Wrong runner directory instructions." not in prompt


@pytest.mark.parametrize("task", ["", " ", "\n", "x" * 65537])
async def test_helper_task_validation(tmp_path: Path, task: str) -> None:
    resolver = (await WorkflowRunner(tmp_path).project()).resolver
    descriptor = await resolver.describe("builtin:helper")
    with pytest.raises(ValidationError):
        descriptor.validate_input({"task": task})


@pytest.mark.parametrize("agents", [["invalid"], ["builtin:helper", "builtin:helper"]])
def test_agent_configuration_validation(agents: list[str]) -> None:
    with pytest.raises(pydantic.ValidationError):
        settings.AgentSettings(agents=agents)


def test_helper_overrides_and_tool_boundaries() -> None:
    defaults = settings.Settings(weak_model="cheap", thinking_level="high")
    assert settings.HelperSettings().llm_overrides(defaults) == defaults.llm_overrides(
        settings.ModelTier.WEAK
    )
    for invalid in (
        {"max_rounds": 0},
        {"thinking_level": "huge"},
        {"temperature": 3},
        {"max_rounds": True},
    ):
        with pytest.raises(pydantic.ValidationError):
            settings.HelperSettings.model_validate(invalid)
    helper = {binding.definition.name for binding in workflow_tools.helper_tools()}
    assert not helper.intersection(
        {"apply_patch", "run_agent", "write_stdin", "update_plan"}
    )
    assert tools.apply_patch_tool().definition.name == "apply_patch"


@pytest.mark.parametrize("version", [2, 3, 4, 5, 6])
async def test_agent_web_fetch_defaults_and_versioned_resume(
    tmp_path: Path, version: int
) -> None:
    configure(tmp_path, tmp_path)
    backend = FakeProvider([answer("done"), answer("continued")])
    workflows = {
        **registry.WORKFLOWS,
        "agent": replace(registry.agent, version=version),
    }
    with patch.object(provider, "ConnectProvider", return_value=backend):
        with patch.object(registry, "WORKFLOWS", workflows):
            async with client.embedded(tmp_path) as connection:
                accepted = await connection.start(
                    protocol.Start(reference="builtin:agent", idempotency_key="start")
                )
                await reply(
                    connection,
                    await pending(connection, accepted.execution_id),
                    "hello",
                )
                waiting = await pending(connection, accepted.execution_id)
                assert isinstance(waiting.payload, dict)
                assert waiting.payload.get("max_image_bytes", 786432) == (
                    3145728 if version >= 6 else 786432
                )
                names = {tool.name for tool in backend.requests[0].tools}
                assert ("web_fetch" in names) == (version >= 4)
                assert "prefer web_fetch" in str(backend.requests[0].system_prompt)
        async with client.embedded(tmp_path) as connection:
            restored = await pending(connection, accepted.execution_id)
            assert restored.request_id == waiting.request_id
            assert len(backend.requests) == 1
            await reply(connection, restored, "continue")
            await pending(connection, accepted.execution_id)
            assert len(backend.requests) == 2
            assert {tool.name for tool in backend.requests[-1].tools} == names
            await connection.stop(accepted.execution_id)
            await settled(connection, accepted.execution_id)


@pytest.mark.parametrize("version", [5, 6, 8])
async def test_agent_replays_recorded_settings_contract(
    tmp_path: Path, version: int
) -> None:
    configure(
        tmp_path,
        tmp_path,
        (
            '[components.tools.collections.agent]\ntools = ["start_agent", "send_agent"]\n'
            if version == 8
            else ""
        ),
    )
    backend = FakeProvider([answer("done"), answer("continued")])
    workflows = {
        **registry.WORKFLOWS,
        "agent": replace(registry.agent, version=version),
    }

    async def historical_get_config(
        ctx: WorkflowExecutionContext,
        name: str,
        default: pydantic.JsonValue,
        *,
        model: type[settings.AgentSettings],
        contract_digest: str,
    ) -> pydantic.JsonValue:
        assert name == "workflows.agent"
        return await get_config(
            ctx,
            name,
            default,
            model=settings.AgentSettings,
            contract_digest="09ce45b5d8167129ef792c74b2b76b194637972068de36886f7dccea342f3f3b",
        )

    with patch.object(provider, "ConnectProvider", return_value=backend):
        with (
            patch.object(registry, "WORKFLOWS", workflows),
            patch(
                "vectorops.runner.workflows.agent.get_config",
                side_effect=historical_get_config,
            ),
        ):
            async with client.embedded(tmp_path) as connection:
                accepted = await connection.start(
                    protocol.Start(reference="builtin:agent", idempotency_key="start")
                )
                await reply(
                    connection,
                    await pending(connection, accepted.execution_id),
                    "hello",
                )
                waiting = await pending(connection, accepted.execution_id)
        async with client.embedded(tmp_path) as connection:
            restored = await pending(connection, accepted.execution_id)
            assert restored.request_id == waiting.request_id
            assert len(backend.requests) == 1
            await reply(connection, restored, "continue")
            await pending(connection, accepted.execution_id)
            assert len(backend.requests) == 2
            names = {tool.name for tool in backend.requests[-1].tools}
            assert ("start_agent" in names) is (version == 8)
            await connection.stop(accepted.execution_id)
            await settled(connection, accepted.execution_id)


def test_web_fetch_is_agent_only_by_default() -> None:
    collections = workflow_tools.default_collections([])
    assert "web_fetch" in collections["agent"].tools
    assert "web_fetch" not in collections["helper"].tools


@pytest.mark.parametrize(
    "version,policy,compacts",
    [
        (4, "omitted", False),
        (5, "omitted", True),
        (5, "custom", False),
        (5, "disabled", False),
    ],
)
async def test_agent_default_compaction_threshold_and_versioned_resume(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    version: int,
    policy: str,
    compacts: bool,
) -> None:
    configure(tmp_path, tmp_path)
    monkeypatch.setattr(
        connect,
        "default_model_registry",
        connect.ModelRegistry(
            [
                connect.ModelSpec(
                    provider="test",
                    model="strong",
                    api_family="test",
                    context_window=1000000,
                    max_output_tokens=128000,
                )
            ]
        ),
    )
    responses = []
    for tokens in (100000, 200000, 300000, 500000, 790000, 800000):
        response = answer("Progress")
        response.usage = connect.Usage(
            input_tokens=tokens, output_tokens=10, completeness="final"
        )
        responses.append(response)
    if compacts:
        responses.append(
            answer("The user requires verified behavior. Implementation is unfinished.")
        )
    responses.append(answer("Continued"))
    backend = FakeProvider(responses)
    workflows = {
        **registry.WORKFLOWS,
        "agent": replace(registry.agent, version=version),
    }
    with patch.object(provider, "ConnectProvider", return_value=backend):
        with patch.object(registry, "WORKFLOWS", workflows):
            async with client.embedded(tmp_path) as connection:
                if policy != "omitted":
                    await connection.set_configuration(
                        "components.llm.profiles.strong.compaction",
                        (
                            None
                            if policy == "disabled"
                            else {"trigger_threshold_ratio": 0.9}
                        ),
                    )
                accepted = await connection.start(
                    protocol.Start(reference="builtin:agent", idempotency_key="start")
                )
                waiting = await pending(connection, accepted.execution_id)
                for index in range(6):
                    await reply(
                        connection,
                        waiting,
                        "Preserve the user requirements and verify behavior. " * 200,
                    )
                    waiting = await pending(connection, accepted.execution_id)
                    assert len(backend.requests) == index + 1 + int(
                        compacts and index == 5
                    )
                if compacts:
                    summary = backend.requests[-1]
                    assert summary.tools == []
                    assert str(summary.system_prompt).startswith(
                        "Summarize this conversation"
                    )
                    assert "Preserve the user requirements" in str(summary.messages)
        async with client.embedded(tmp_path) as connection:
            restored = await pending(connection, accepted.execution_id)
            assert restored.request_id == waiting.request_id
            assert len(backend.requests) == 6 + int(compacts)
            await reply(connection, restored, "Continue")
            await pending(connection, accepted.execution_id)
            assert len(backend.requests) == 7 + int(compacts)
            if compacts:
                assert "generated continuation summary" in str(
                    backend.requests[-1].messages[0].content
                )
            await connection.stop(accepted.execution_id)
            await settled(connection, accepted.execution_id)
