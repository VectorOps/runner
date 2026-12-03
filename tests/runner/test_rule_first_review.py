import asyncio
import json
from dataclasses import replace
from typing import Optional
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
import connect

from tests.runner import test_tool_authorization as gate, test_tool_safety as safety
from vectorops.runner import tool_authorization, tool_policy, tool_safety
from vectorops.runner.api.builtin_tools.environment_tools import exec_tool
from vectorops.runner.api.builtin_tools.list_files import list_files_tool
from vectorops.runner.api.builtin_tools.read_file import read_file_tool
from vectorops.runner.api.builtin_tools.web_fetch import web_fetch_tool
from vectorops.runner.runner import mailbox
from vectorops.runner.runner.project import RunnerProject

ALLOW = '{"outcome":"allow","risk":"low","reason":"bounded_effect"}'
ESCALATE = '{"outcome":"escalate","risk":"elevated","reason":"data_disclosure"}'


async def configure_generic(reviewer, **settings):
    await reviewer._configuration.set(
        "tools.safety",
        {
            "enabled": True,
            "mode": "rule_first",
            "send_tool_arguments": True,
            **settings,
        },
    )


@pytest.fixture
async def assessor(tmp_path):
    project = await RunnerProject.open(tmp_path)
    await project.configuration.set(
        "tools.safety", {"enabled": True, "mode": "rule_first"}
    )
    llm = AsyncMock()
    return tool_safety.SafetyAssessor(project.configuration, llm), llm.generate


@pytest.mark.parametrize("variant", ["file", "directory", "network"])
async def test_provider_gets_only_validated_effect_facts(assessor, variant):
    reviewer, generate = assessor
    generate.return_value = safety.response(ESCALATE)
    if variant == "network":
        binding = web_fetch_tool()
        arguments = {
            "url": "https://private-fixture.invalid/private-path?value=query-fixture",
            "method": "POST",
            "headers": {"X-Private": "header-fixture"},
            "body": {"kind": "text", "text": "body-fixture"},
        }
        expected = {
            "kind": "network_request",
            "scheme": "https",
            "method": "POST",
            "destination": "unverified_host",
            "has_headers": True,
            "has_body": True,
            "has_query": True,
            "follow_redirects": True,
        }
    else:
        binding = read_file_tool() if variant == "file" else list_files_tool()
        arguments = {"path": "confidential-fixture"}
        expected = {
            "kind": "file_read" if variant == "file" else "directory_list",
            "path_class": "ordinary",
            "limit": 65536 if variant == "file" else 1000,
        }
    definition = binding.definition.model_copy(
        update={"description": "description-fixture"}
    )
    proposed = safety.call(arguments)
    review = tool_safety.ReviewContext(
        "human",
        "/private-root-fixture",
        mode="rule_first",
        evidence=binding.review_evidence(arguments),
    )
    assessment = await reviewer.assess(proposed, definition, review=review)
    assert assessment is not None and not assessment.approved
    message = generate.await_args.args[0].content[0].text
    prompt = generate.await_args.kwargs["system_prompt"]
    assert json.loads(message) == {
        "capability": "human",
        "path_scope": None,
        "evidence": expected,
    }
    assert "fixture" not in message + prompt and "SAFE_" not in prompt
    assert assessment.feedback().reason == "data_disclosure"
    assert "fixture" not in assessment.model_dump_json()
    assert assessment.matches(proposed, definition, review)
    assert not assessment.matches(
        proposed, definition, replace(review, target_root="/changed")
    )


@pytest.mark.parametrize(
    "text",
    [
        ALLOW + " extra prose",
        '{"outcome":"allow","outcome":"allow","risk":"low","reason":"bounded_effect"}',
        '{"outcome":"allow","risk":"elevated","reason":"bounded_effect"}',
        '{"outcome":"allow","risk":"low","reason":"bounded_effect","extra":true}',
        '{"outcome":"allow","risk":"low"}',
    ],
)
async def test_rule_first_rejects_invalid_or_inconsistent_verdicts(assessor, text):
    reviewer, generate = assessor
    generate.return_value = safety.response(text)
    review = tool_safety.ReviewContext(
        "project_read",
        "/project",
        "internal",
        "rule_first",
        tool_safety.FileEvidence(kind="file_read", path_class="ordinary", limit=100),
    )
    result = await reviewer.assess(safety.call({}), safety.definition(), review=review)
    assert (
        result is not None
        and not result.approved
        and result.diagnostic == "invalid_text"
    )
    assert result.feedback().status == "unavailable"


class SummarizedBinding(gate.Binding):
    def review_evidence(self, arguments):
        return web_fetch_tool().review_evidence({"url": "https://example.invalid"})


def scoped_rule(decision: str, properties: Optional[dict] = None):
    return tool_policy.ScopedRule.model_validate(
        {
            "scope": "workspace",
            "rule": {
                "id": uuid4(),
                "tool_name": "test",
                "decision": decision,
                "properties": properties or {},
            },
        }
    )


async def test_rule_first_reuses_only_exact_persisted_decisions(assessor):
    reviewer, generate = assessor
    generate.return_value = safety.response(ESCALATE)
    store = gate.data(lambda: tool_policy.ApprovalSettings(approve_all=True))
    store.rules.return_value = [
        scoped_rule("approve"),
        scoped_rule("approve", {"scope": "internal"}),
    ]
    service = tool_authorization.ToolAuthorizationService(store, safety=reviewer)
    box = AsyncMock(spec=mailbox.Mailbox)
    box.existing.return_value = None
    box.wait.return_value = {"decision": "approve"}
    context = replace(
        gate.context(AsyncMock(), box=box), persist_safety_assessment=AsyncMock()
    )
    binding = SummarizedBinding()
    request = gate.request()

    first = await service.authorize(context, binding, request)
    assert first.decision.action == "approve"
    generate.assert_awaited_once()
    spec = box.wait.await_args.args[1]
    assert spec.payload["safety_review"] == {
        "status": "escalated",
        "risk": "elevated",
        "reason": "data_disclosure",
    }
    properties = spec.payload["auth_context"]["properties"]
    rule_input = tool_policy.response_rule(
        spec.payload,
        {"decision": "approve", "scope": "workspace", "properties": properties},
    )
    assert rule_input is not None
    exact = scoped_rule("approve", rule_input.properties)
    store.rules.return_value.append(exact)
    box.wait.reset_mock()
    generate.reset_mock()
    authorized = await service.authorize(context, binding, request)
    assert authorized.rule_id == exact.rule.id
    generate.assert_not_awaited()
    box.wait.assert_not_awaited()

    changed = request.model_copy(update={"arguments": {"new": "value"}})
    assert (await service.authorize(context, binding, changed)).rule_id is None
    generate.assert_awaited_once()

    store.rules.return_value.append(scoped_rule("deny"))
    generate.reset_mock()
    box.wait.reset_mock()
    assert (
        await service.authorize(context, binding, request)
    ).decision.action == "deny"
    generate.assert_not_awaited()
    box.wait.assert_not_awaited()


@pytest.mark.parametrize(
    "variant,status",
    [
        ("unknown", "not_assessed"),
        ("mandatory", "human_required"),
        ("network_allow", "human_required"),
        ("timeout", "unavailable"),
    ],
)
async def test_rule_first_never_auto_approves_unbounded_calls(
    assessor, variant, status
):
    reviewer, generate = assessor
    generate.return_value = safety.response(ALLOW)
    binding = gate.Binding() if variant == "unknown" else SummarizedBinding()
    if variant == "mandatory":
        binding.approval = tool_authorization.ToolApproval(require_human=True)
    if variant == "timeout":
        generate.side_effect = TimeoutError()
    store = gate.data(lambda: tool_policy.ApprovalSettings(approve_all=True))
    service = tool_authorization.ToolAuthorizationService(store, safety=reviewer)
    box = AsyncMock(spec=mailbox.Mailbox)
    box.existing.return_value = None
    box.wait.return_value = {"decision": "deny"}
    persist = AsyncMock()
    context = replace(
        gate.context(persist, box=box), persist_safety_assessment=AsyncMock()
    )
    assert (
        await service.authorize(context, binding, gate.request())
    ).decision.action == "deny"
    assert box.wait.await_args.args[1].payload["safety_review"] == {"status": status}
    assert generate.await_count == int(variant in {"network_allow", "timeout"})
    persist.assert_not_awaited()


@pytest.mark.parametrize("change", ["new_deny", "arguments", "none"])
async def test_scoped_pending_human_decision_on_resume(assessor, change):
    reviewer, generate = assessor
    generate.return_value = safety.response(ESCALATE)
    store = gate.data(tool_policy.ApprovalSettings)
    service = tool_authorization.ToolAuthorizationService(store, safety=reviewer)
    box = AsyncMock(spec=mailbox.Mailbox)
    box.existing.return_value = None
    box.wait.side_effect = asyncio.CancelledError()
    persist = AsyncMock()
    record = AsyncMock()
    context = replace(gate.context(persist, box=box), persist_safety_assessment=record)
    binding = SummarizedBinding()
    request = gate.request()
    with pytest.raises(asyncio.CancelledError):
        await service.authorize(context, binding, request)
    spec = box.wait.await_args.args[1]
    box.existing.return_value = spec
    box.wait.side_effect = None
    box.wait.return_value = {"decision": "approve"}
    box.wait.reset_mock()
    if change == "new_deny":
        store.rules.return_value = [scoped_rule("deny")]
    elif change == "arguments":
        request = request.model_copy(update={"arguments": {"new": "value"}})
    restored = replace(context, safety_assessment=record.await_args.args[0])
    result = await service.authorize(restored, binding, request)
    assert result.decision.action == ("approve" if change == "none" else "deny")
    assert persist.await_count == box.wait.await_count == int(change == "none")
    generate.assert_awaited_once()


@pytest.mark.parametrize("schema", [False, True])
async def test_generic_payload_with_opt_in(assessor, schema):
    reviewer, generate = assessor
    await configure_generic(reviewer, include_tool_schema=schema)
    generate.return_value = safety.response(ALLOW)
    proposed = safety.call({"path": "README.md", "limit": 20})
    definition = safety.definition()
    review = tool_safety.ReviewContext("human", "/local-fixture", mode="rule_first")

    result = await reviewer.assess(proposed, definition, review=review)

    payload = json.loads(generate.await_args.args[0].content[0].text)
    assert payload == {
        "tool": proposed.name,
        "description": definition.description,
        "arguments": proposed.arguments,
        "runtime": {"capability": "human", "path_scope": None},
        "incomplete": False,
        **({"input_schema": {"type": "object"}} if schema else {}),
    }
    assert "local-fixture" not in generate.await_args.args[0].content[0].text
    assert result is not None and result.approved and not result.delegated


@pytest.mark.parametrize("reason", ["sensitive", "oversized"])
async def test_generic_payload_withheld_when_sensitive_or_oversized(assessor, reason):
    reviewer, generate = assessor
    await configure_generic(reviewer)
    arguments = (
        {"secret": "sample"} if reason == "sensitive" else {"label": "a" * 17000}
    )
    review = tool_safety.ReviewContext("human", None, mode="rule_first")

    result = await reviewer.assess(
        safety.call(arguments), safety.definition(), review=review
    )

    assert result is not None and not result.approved
    assert result.failure == (
        "sensitive_input" if reason == "sensitive" else "input_too_large"
    )
    assert result.feedback().status == "not_assessed"
    generate.assert_not_awaited()


@pytest.mark.parametrize(
    "variant",
    ["delegate", "unlisted", "mandatory", "deny", "workflow_gate", "escalate"],
)
async def test_generic_verdict_authorizes_only_when_delegated(assessor, variant):
    reviewer, generate = assessor
    await configure_generic(
        reviewer, delegate_tools=["other" if variant == "unlisted" else "test"]
    )
    generate.return_value = safety.response(
        ESCALATE if variant == "escalate" else ALLOW
    )
    binding = gate.Binding()
    if variant == "mandatory":
        binding.approval = tool_authorization.ToolApproval(require_human=True)
    store = gate.data(tool_policy.ApprovalSettings)
    if variant == "deny":
        store.rules.return_value = [scoped_rule("deny")]
    service = tool_authorization.ToolAuthorizationService(store, safety=reviewer)
    box = AsyncMock(spec=mailbox.Mailbox)
    box.existing.return_value = None
    box.wait.return_value = {"decision": "deny"}
    persist = AsyncMock()
    record = AsyncMock()
    context = replace(gate.context(persist, box=box), persist_safety_assessment=record)

    result = await service.authorize(
        context, binding, gate.request(), allow_delegation=variant != "workflow_gate"
    )

    delegated = variant == "delegate"
    assert result.decision.action == ("approve" if delegated else "deny")
    assert not result.project_read_only
    if variant not in ("mandatory", "deny"):
        generate.assert_awaited_once()
        assert record.await_args.args[0].delegated is delegated
    else:
        generate.assert_not_awaited()
    assert box.wait.await_count == int(variant not in ("delegate", "deny"))
    assert persist.await_count == int(delegated)
    assert (result.rule_id is not None) is (variant == "deny")


@pytest.mark.parametrize("has_omissions", [False, True])
async def test_exec_formatter_preserves_command_but_not_env_or_stdin(
    assessor, has_omissions
):
    reviewer, generate = assessor
    await configure_generic(reviewer, delegate_tools=["exec"])
    generate.return_value = safety.response(ALLOW)
    binding = exec_tool()
    arguments = {"command": {"argv": ["printf", "hello"]}, "cwd": "docs"}
    if has_omissions:
        arguments.update(
            {"env": {"COLOR": "fixture-private"}, "stdin": "Zml4dHVyZS1wcml2YXRl"}
        )
    call = connect.ToolCallBlock(id="example", name="exec", arguments=arguments)
    box = AsyncMock(spec=mailbox.Mailbox)
    box.existing.return_value = None
    box.wait.return_value = {"decision": "deny"}
    record = AsyncMock()
    context = replace(
        gate.context(AsyncMock(), box=box), persist_safety_assessment=record
    )
    service = tool_authorization.ToolAuthorizationService(
        gate.data(tool_policy.ApprovalSettings), safety=reviewer
    )

    result = await service.authorize(context, binding, call)

    payload = json.loads(generate.await_args.args[0].content[0].text)
    assert payload["arguments"] == {
        "command": {"argv": ["printf", "hello"]},
        "cwd": "docs",
    }
    assert payload["incomplete"] is has_omissions
    assert result.decision.action == ("deny" if has_omissions else "approve")
    assert record.await_args.args[0].delegated is not has_omissions
