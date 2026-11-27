from dataclasses import replace
import hashlib
import json
from typing import Optional
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
import connect

from tests.runner import test_tool_authorization as gate
from tests.runner.test_tool_safety import assessment
from vectorops.runner import tool_authorization, tool_policy, tool_safety
from vectorops.runner.runner import mailbox
from vectorops.runner.runner.errors import AuthorizationPersistenceError


def recovered_assessment(approved: bool) -> tool_safety.Assessment:
    binding = gate.Binding()
    payload = {
        "tool": "test",
        "version": 1,
        "definition_digest": tool_authorization.digest(
            binding.definition.model_dump(mode="json")
        ),
        "description": binding.definition.description,
        "arguments": {},
    }
    return assessment(approved).model_copy(
        update={
            "input_digest": hashlib.sha256(
                json.dumps(payload, sort_keys=True, allow_nan=False).encode()
            ).hexdigest()
        }
    )


class BoundedBinding(gate.Binding):
    safety_capability: tool_safety.ApprovalCapability = "bounded"


def reviewer(result: tool_safety.Assessment) -> Mock:
    assessor = Mock(spec=tool_safety.Assessor)
    assessor.enabled.return_value = True

    async def assess(
        call: tool_policy.ToolCall,
        definition: connect.ToolSpec,
        *,
        review: Optional[tool_safety.ReviewContext],
    ) -> tool_safety.Assessment:
        assert review is not None
        return result.model_copy(
            update={
                "capability": review.capability,
                "input_digest": tool_safety._review_digest(
                    tool_safety._input_text(call, definition), review
                ),
            }
        )

    assessor.assess = AsyncMock(side_effect=assess)
    return assessor


@pytest.mark.parametrize("approved", [True, False])
async def test_assessment_is_persisted_before_authorization_or_human_wait(
    approved: bool,
) -> None:
    result = assessment(approved).model_copy(
        update={"diagnostic": None if approved else "confirmation_required"}
    )
    assessor = reviewer(result)
    trace: list[str] = []

    async def record(value: tool_safety.Assessment) -> None:
        assert value.approved == result.approved and value.capability == "bounded"
        trace.append("assessment")

    async def authorize() -> None:
        trace.append("authorization")

    async def wait(*args: object) -> dict[str, str]:
        trace.append("human")
        return {"decision": "approve"}

    box = Mock(spec=mailbox.Mailbox)
    box.existing = AsyncMock(return_value=None)
    box.wait = AsyncMock(side_effect=wait)
    context = replace(
        gate.context(authorize, box=box), persist_safety_assessment=record
    )
    service = tool_authorization.ToolAuthorizationService(
        gate.data(tool_policy.ApprovalSettings), safety=assessor
    )
    decision = await service.authorize(context, BoundedBinding(), gate.request())
    assert decision.error is None and decision.rule_id is None
    assert trace == (
        ["assessment", "authorization"]
        if approved
        else ["assessment", "human", "authorization"]
    )
    assessor.assess.assert_awaited_once()


@pytest.mark.parametrize("approved", [True, False])
async def test_recovered_assessment_is_not_repeated(approved: bool) -> None:
    assessor = Mock(spec=tool_safety.Assessor)
    assessor.assess = AsyncMock(side_effect=AssertionError("assessment repeated"))
    box = Mock(spec=mailbox.Mailbox)
    box.existing = AsyncMock(return_value=None)
    box.wait = AsyncMock(return_value={"decision": "deny"})
    persist = AsyncMock()
    context = replace(
        gate.context(persist, box=box), safety_assessment=recovered_assessment(approved)
    )
    service = tool_authorization.ToolAuthorizationService(
        gate.data(tool_policy.ApprovalSettings), safety=assessor
    )
    result = await service.authorize(context, gate.Binding(), gate.request())
    assert (result.error is None) is approved
    assert box.wait.await_count == int(not approved)
    assert persist.await_count == int(approved)
    assessor.assess.assert_not_awaited()


@pytest.mark.parametrize("change", ["arguments", "definition", "version"])
async def test_recovered_approval_is_bound_to_original_call(change: str) -> None:
    assessor = Mock(spec=tool_safety.Assessor)
    assessor.assess = AsyncMock(side_effect=AssertionError("reassessment"))
    binding = gate.Binding()
    request = gate.request()
    if change == "arguments":
        request = request.model_copy(update={"arguments": {"value": "changed"}})
    elif change == "definition":
        binding.definition = binding.definition.model_copy(
            update={"description": "changed"}
        )
    else:
        binding.version = 2
    persist = AsyncMock()
    context = replace(
        gate.context(persist), safety_assessment=recovered_assessment(True)
    )
    service = tool_authorization.ToolAuthorizationService(
        gate.data(tool_policy.ApprovalSettings), safety=assessor
    )
    result = await service.authorize(context, binding, request)
    assert result.error is not None and "changed" in str(result.error)
    persist.assert_not_awaited()
    assessor.assess.assert_not_awaited()


@pytest.mark.parametrize(
    "path",
    [
        "authorized",
        "pending",
        "approve_all",
        "allow_rule",
        "deny_rule",
        "mandatory",
        "invalid",
    ],
)
async def test_assessor_cannot_override_existing_authority(path: str) -> None:
    assessor = Mock(spec=tool_safety.Assessor)
    assessor.enabled.return_value = path not in {"approve_all", "allow_rule"}
    assessor.assess = AsyncMock(side_effect=AssertionError("unexpected assessment"))
    store = gate.data(
        lambda: tool_policy.ApprovalSettings(approve_all=path == "approve_all")
    )
    policy = tool_policy.ToolPolicy()
    if path == "mandatory":
        policy.register_check("mandatory", AsyncMock(return_value="blocked"))
    if path.endswith("_rule"):
        store.rules.return_value = [
            tool_policy.ScopedRule(
                scope="workspace",
                rule=tool_policy.AuthorizationRule(
                    id=uuid4(),
                    tool_name="test",
                    decision="approve" if path == "allow_rule" else "deny",
                ),
            )
        ]
    box = Mock(spec=mailbox.Mailbox)
    existing = tool_policy.ToolApprovalRequest(
        call=gate.request(), tool=gate.Binding().definition, tool_version=1
    ).input_spec()
    box.existing = AsyncMock(return_value=existing if path == "pending" else None)
    box.wait = AsyncMock(return_value={"decision": "deny"})
    context = gate.context(AsyncMock(), box=box, authorized=path == "authorized")
    service = tool_authorization.ToolAuthorizationService(
        store, policy, safety=assessor
    )
    result = await service.authorize(
        context, gate.Binding(invalid=path == "invalid"), gate.request()
    )
    assert (result.error is None) is (
        path in {"authorized", "approve_all", "allow_rule"}
    )
    assessor.assess.assert_not_awaited()


@pytest.mark.parametrize("missing", [False, True])
async def test_assessment_storage_failure_prevents_execution_and_human_request(
    missing: bool,
) -> None:
    assessor = reviewer(assessment())
    box = Mock(spec=mailbox.Mailbox)
    box.existing = AsyncMock(return_value=None)
    persist = AsyncMock()
    context = replace(
        gate.context(persist, box=box),
        persist_safety_assessment=(
            None if missing else AsyncMock(side_effect=OSError("write failed"))
        ),
    )
    service = tool_authorization.ToolAuthorizationService(
        gate.data(tool_policy.ApprovalSettings), safety=assessor
    )
    with pytest.raises(AuthorizationPersistenceError):
        await service.authorize(context, gate.Binding(), gate.request())
    persist.assert_not_awaited()
    box.wait.assert_not_called()


async def test_disabled_assessor_preserves_human_confirmation() -> None:
    assessor = Mock(spec=tool_safety.Assessor)
    assessor.enabled.return_value = False
    assessor.assess = AsyncMock(return_value=None)
    box = Mock(spec=mailbox.Mailbox)
    box.existing = AsyncMock(return_value=None)
    box.wait = AsyncMock(return_value={"decision": "deny"})
    record = AsyncMock()
    context = replace(
        gate.context(AsyncMock(), box=box), persist_safety_assessment=record
    )
    service = tool_authorization.ToolAuthorizationService(
        gate.data(tool_policy.ApprovalSettings), safety=assessor
    )
    result = await service.authorize(context, gate.Binding(), gate.request())
    assert result.error is not None
    box.wait.assert_awaited_once()
    record.assert_not_awaited()


@pytest.mark.parametrize("grant", ["approve_all", "allow_rule"])
@pytest.mark.parametrize(
    "diagnostic", ["explicit_unsafe", "invalid_text", "timeout", None]
)
async def test_review_cannot_be_bypassed_by_grants(
    grant: str, diagnostic: Optional[str]
) -> None:
    store = gate.data(
        lambda: tool_policy.ApprovalSettings(approve_all=grant == "approve_all")
    )
    if grant == "allow_rule":
        store.rules.return_value = [
            tool_policy.ScopedRule(
                scope="workspace",
                rule=tool_policy.AuthorizationRule(
                    id=uuid4(), tool_name="test", decision="approve"
                ),
            )
        ]
    box = Mock(spec=mailbox.Mailbox)
    box.existing = AsyncMock(return_value=None)
    box.wait = AsyncMock(return_value={"decision": "approve"})
    persist = AsyncMock()
    record = AsyncMock()
    context = replace(gate.context(persist, box=box), persist_safety_assessment=record)
    assessor = reviewer(
        assessment(diagnostic is None).model_copy(update={"diagnostic": diagnostic})
    )
    service = tool_authorization.ToolAuthorizationService(store, safety=assessor)
    result = await service.authorize(context, gate.Binding(), gate.request())
    assert (result.error is None) is (diagnostic is None)
    assert box.wait.await_count == int(diagnostic is None)
    assert persist.await_count == int(diagnostic is None)
    record.assert_awaited_once()
    assessor.assess.assert_awaited_once()


async def test_mandatory_human_binding_cannot_be_auto_approved() -> None:
    binding = BoundedBinding()
    binding.approval = tool_authorization.ToolApproval(require_human=True)
    box = Mock(spec=mailbox.Mailbox)
    box.existing = AsyncMock(return_value=None)
    box.wait = AsyncMock(return_value={"decision": "deny"})
    assessor = reviewer(assessment())
    service = tool_authorization.ToolAuthorizationService(
        gate.data(lambda: tool_policy.ApprovalSettings(approve_all=True)),
        safety=assessor,
    )
    result = await service.authorize(
        gate.context(AsyncMock(), box=box), binding, gate.request()
    )
    assert result.error is not None
    box.wait.assert_awaited_once()
    assessor.assess.assert_not_called()


async def test_workspace_denial_wins_over_workflow_grant_during_review() -> None:
    store = gate.data(lambda: tool_policy.ApprovalSettings(approve_all=True))
    store.rules.return_value = [
        tool_policy.ScopedRule(
            scope="workspace",
            rule=tool_policy.AuthorizationRule(
                id=uuid4(), tool_name="test", decision="deny"
            ),
        ),
        tool_policy.ScopedRule(
            scope="workflow",
            rule=tool_policy.AuthorizationRule(
                id=uuid4(), tool_name="test", decision="approve"
            ),
        ),
    ]
    assessor = reviewer(assessment())
    service = tool_authorization.ToolAuthorizationService(store, safety=assessor)
    result = await service.authorize(
        gate.context(AsyncMock()), BoundedBinding(), gate.request()
    )
    assert result.error is not None
    assert result.rule_id == store.rules.return_value[0].rule.id
    assessor.assess.assert_not_awaited()


async def test_recorded_block_survives_disabling_review() -> None:
    assessor = reviewer(
        assessment(False).model_copy(update={"diagnostic": "explicit_unsafe"})
    )
    store = gate.data(lambda: tool_policy.ApprovalSettings(approve_all=True))
    service = tool_authorization.ToolAuthorizationService(store, safety=assessor)
    persist = AsyncMock()
    record = AsyncMock()
    context = replace(gate.context(persist), persist_safety_assessment=record)
    assert (
        await service.authorize(context, BoundedBinding(), gate.request())
    ).error is not None
    saved = record.call_args.args[0]
    assessor.enabled.return_value = False
    restored = replace(context, safety_assessment=saved)
    result = await service.authorize(restored, BoundedBinding(), gate.request())
    assert result.error is not None and "blocked by safety" in str(result.error)
    assessor.assess.assert_awaited_once()
    record.assert_awaited_once()
    persist.assert_not_awaited()
