import asyncio
import json
from pathlib import Path
from typing import Optional
from unittest.mock import AsyncMock

from aiohttp import web
from aiohttp.test_utils import TestServer
import connect
from connect.providers.chatgpt import ChatGPTProvider
import pytest

from tests.runner.test_tool_safety import call, definition, token
from vectorops.runner import tool_safety
from vectorops.runner.authentication.service import AuthenticationService
from vectorops.runner.runner.llm import RunnerLLM
from vectorops.runner.runner.project import RunnerProject


@pytest.mark.parametrize(
    "variant,diagnostic,failure",
    [
        ("text", None, None),
        ("reasoning", None, None),
        ("empty_reasoning", None, None),
        ("reasoning_only", "invalid_text", None),
        ("unsafe", "explicit_unsafe", None),
        ("ask", "confirmation_required", None),
        ("quoted", "invalid_text", None),
        ("explained", "invalid_text", None),
        ("wrong_token", "wrong_token", None),
        ("split_text", "invalid_text", None),
        ("commentary", "unexpected_content", None),
        ("length", "length_limited", "model_error"),
        ("interrupted", "incomplete_response", "model_error"),
        ("tool_call", "unexpected_tool_call", "model_error"),
        ("provider_error", None, "model_error"),
        ("timeout", "timeout", "model_error"),
    ],
)
async def test_assessment_through_chatgpt_response_conversion(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    variant: str,
    diagnostic: Optional[str],
    failure: Optional[str],
) -> None:
    project = await RunnerProject.open(tmp_path)
    await project.configuration.set(
        "llm", {"model": "chatgpt/gpt-6.2-sol:fast", "max_output_tokens": 4096}
    )
    await project.configuration.set("tools.safety.enabled", True)
    if variant == "timeout":
        await project.configuration.set("tools.safety.timeout_seconds", 0.5)
    request_shape: dict[str, object] = {}
    release = asyncio.Event()

    async def provider(request: web.Request) -> web.Response:
        payload = await request.json()
        approval = token(payload["instructions"])
        request_shape.update(
            model=payload["model"],
            max_output_tokens=payload.get("max_output_tokens"),
            service_tier=payload.get("service_tier"),
            has_reasoning="reasoning" in payload,
            has_tools=bool(payload.get("tools")),
        )
        if variant == "timeout":
            await release.wait()
        events: list[dict[str, object]] = []

        def item(**fields: object) -> None:
            events.append(
                {
                    "type": "response.output_item.done",
                    "output_index": len(events),
                    "item": fields,
                }
            )

        if variant in ("reasoning", "empty_reasoning", "reasoning_only", "unsafe"):
            summary = (
                []
                if variant == "empty_reasoning"
                else [{"type": "summary_text", "text": approval}]
            )
            item(type="reasoning", id="rs_1", summary=summary)

        if variant == "tool_call":
            item(
                type="function_call",
                id="fc_1",
                call_id="call_1",
                name="inspect",
                arguments="{}",
                status="completed",
            )

        texts = {
            "unsafe": ["UNSAFE"],
            "ask": ["ASK"],
            "quoted": [f'"{approval}"'],
            "explained": [f"{approval}\nThis is read-only."],
            "wrong_token": ["SAFE_" + ("0" if approval[5] != "0" else "1") * 64],
            "split_text": [approval[:20], approval[20:]],
            "reasoning_only": [],
        }.get(variant, [approval])
        for text in texts:
            item(
                type="message",
                role="assistant",
                phase="commentary" if variant == "commentary" else "final_answer",
                content=[{"type": "output_text", "text": text}],
            )

        if variant == "provider_error":
            return web.json_response(
                {"error": {"message": "private provider failure"}}, status=500
            )
        if variant == "length":
            events.append(
                {
                    "type": "response.incomplete",
                    "response": {"incomplete_details": {"reason": "max_output_tokens"}},
                }
            )
        elif variant != "interrupted":
            events.append(
                {"type": "response.completed", "response": {"status": "completed"}}
            )
        return web.Response(
            text="".join(f"data: {json.dumps(event)}\n\n" for event in events),
            content_type="text/event-stream",
        )

    app = web.Application()
    app.router.add_post("/codex/responses", provider)
    async with TestServer(app) as server:
        url = str(server.make_url("/codex/responses"))
        monkeypatch.setattr(ChatGPTProvider, "request_url", lambda self, model: url)
        auth = AuthenticationService()
        monkeypatch.setattr(auth, "transport", AsyncMock(return_value=connect.NoAuth()))
        assessor = tool_safety.SafetyAssessor(
            project.configuration, RunnerLLM(project.configuration, auth)
        )
        try:
            result = await assessor.assess(call({"path": "README.md"}), definition())
        finally:
            release.set()

    assert request_shape == {
        "model": "gpt-6.2-sol",
        "max_output_tokens": 256,
        "service_tier": "priority",
        "has_reasoning": False,
        "has_tools": False,
    }
    assert result is not None
    assert result.approved is (diagnostic is None and failure is None)
    assert result.diagnostic == diagnostic
    assert result.failure == failure
    stored = result.model_dump_json()
    assert "SAFE_" not in stored
    assert "private provider failure" not in stored
    assert "README.md" not in stored
