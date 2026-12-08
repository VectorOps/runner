import asyncio
import json

import connect
import pydantic

from tests.fixtures import probe
from vectorops.runner.api import composition, tools
from vectorops.runner.api.mailbox import request_input
import vectorops.runner.api.builtin_tools.agents as agent_tools
from vectorops.runner.api.builtin_tools.agents import (
    list_agents_tool,
    send_agent_tool,
    stop_agent_tool,
)
from vectorops.runner.runner.context import WorkflowExecutionContext
from vectorops.runner.runner.errors import ActivityError


@composition.activity()
async def block_until_stop(ctx, level: int) -> None:
    probe.current.active += 1
    probe.current.started.put_nowait(level)
    try:
        await probe.current.gate.wait()
    finally:
        probe.current.active -= 1


@composition.workflow(
    agent_task_schema={
        "type": "object",
        "properties": {"value": {"type": "integer"}},
        "required": ["value"],
        "additionalProperties": False,
    }
)
async def worker(ctx):
    total = 0
    while True:
        task = await ctx.mailbox.receive("tasks")
        value = task.input["value"]
        if value == "fail":
            raise ValueError("private exception details")
        if value == "block":
            await asyncio.Event().wait()
        if value == "tracked_block":
            await block_until_stop(2)
        if value == "reply_then_fail":
            await ctx.agent.reply(task, 7)
            raise ValueError("after a committed reply")
        total += value
        await ctx.agent.reply(task, total)


@composition.workflow()
async def returns_once(ctx: WorkflowExecutionContext) -> str:
    return "one-shot result"


@composition.workflow(agent_task_schema={"type": "object"})
async def requires_setup(ctx: WorkflowExecutionContext, setup: str) -> str:
    return setup


@composition.workflow()
async def run_mismatched(
    ctx: WorkflowExecutionContext, input: dict[str, pydantic.JsonValue]
) -> pydantic.JsonValue:
    reference = "builtin:worker"
    tool = await tools.subagent_tool([reference])
    result = await tools.invoke_tool(
        tool,
        connect.ToolCallBlock(
            id="run",
            name="run_agent",
            arguments={"reference": reference, "input": input},
        ),
    )
    return result.model_dump(mode="json")


@composition.workflow()
async def start_mismatched(
    ctx: WorkflowExecutionContext,
    reference: str,
    input: dict[str, pydantic.JsonValue],
) -> pydantic.JsonValue:
    tool = await agent_tools.start_agent_tool(
        agent_tools.StartAgentConfig(references=[reference])
    )
    receipt = await tools.invoke_tool(
        tool,
        connect.ToolCallBlock(
            id="start",
            name="start_agent",
            arguments={"reference": reference, "input": input},
        ),
    )
    recorded = receipt.model_dump(mode="json")
    if receipt.is_error:
        return [recorded]
    return [recorded, await ctx.agent_operation("input")]


@composition.workflow()
async def contracted_followup(ctx: WorkflowExecutionContext) -> pydantic.JsonValue:
    reference = "agent_turns:worker"
    tool = await agent_tools.start_agent_tool(
        agent_tools.StartAgentConfig(references=[reference])
    )
    started = await tool.execute_workflow(
        ctx, {"reference": reference, "input": {"value": 2}}
    )
    block = started.content[0]
    assert isinstance(block, connect.TextBlock)
    agent_id = json.loads(block.text)["agent_id"]
    first = await ctx.agent_operation("input")
    await ctx.agent_operation("input", human={"channel": "test.answer"})
    rejected = await tools.invoke_tool(
        send_agent_tool(),
        connect.ToolCallBlock(
            id="send-invalid",
            name="send_agent",
            arguments={"agent_id": agent_id, "input": {"value": "3"}},
        ),
    )
    await send_agent_tool().execute_workflow(
        ctx, {"agent_id": agent_id, "input": {"value": 3}}
    )
    return [
        tool.definition.description,
        first,
        rejected.model_dump(mode="json"),
        await ctx.agent_operation("input"),
    ]


async def start(ctx, value, **kwargs):
    child = await ctx.spawn_workflow(
        "agent_turns:worker", persistent_agent=True, **kwargs
    )
    return await ctx.agent_operation(
        "send", agent_id=child.workflow_id, input={"value": value}
    )


@composition.workflow()
async def two_turns(ctx):
    await start(ctx, 2, description="counter")
    event1 = await ctx.agent_operation("input")
    status = await list_agents_tool().execute_workflow(ctx, {})
    listing = json.loads(status.content[0].text)
    agent = {"agent_id": listing["agents"][0]["workflow_id"]}
    followup = await send_agent_tool().execute_workflow(
        ctx, {**agent, "input": {"value": 3}}
    )
    event2 = await ctx.agent_operation("input")
    stopped = await stop_agent_tool().execute_workflow(ctx, agent)
    return [
        event1,
        event2,
        listing,
        json.loads(followup.content[0].text),
        json.loads(stopped.content[0].text),
    ]


@composition.workflow()
async def failure(ctx):
    first = await start(ctx, "fail")
    event = await ctx.agent_operation("input")
    return [
        first,
        event,
        await ctx.agent_operation("list"),
        await ctx.agent_operation("drain"),
    ]


@composition.workflow()
async def stop_running(ctx):
    first = await start(ctx, "block")
    agent = {"agent_id": first["agent_id"]}
    rejected = []
    for candidate in (agent, {"agent_id": "foreign"}):
        try:
            await ctx.agent_operation("send", **candidate, input={"value": 2})
        except ActivityError as exc:
            rejected.append(exc.error.message)
    await stop_agent_tool().execute_workflow(ctx, agent)
    cancelled = await ctx.agent_operation("input")
    try:
        await ctx.agent_operation("send", **agent, input={"value": 2})
    except ActivityError as exc:
        rejected.append(exc.error.message)
    return [rejected, cancelled, await ctx.agent_operation("list")]


@composition.workflow()
async def parallel(ctx):
    slow = await start(ctx, "block")
    fast = await start(ctx, 1)
    result = await ctx.agent_operation("input")
    await stop_agent_tool().execute_workflow(ctx, {"agent_id": slow["agent_id"]})
    return [fast, result]


@composition.workflow()
async def nesting_worker(ctx):
    await ctx.mailbox.receive("tasks")
    await start(ctx, "tracked_block")
    await block_until_stop(1)


@composition.workflow()
async def stop_nested_execution(ctx):
    child = await ctx.spawn_workflow(
        "agent_turns:nesting_worker", persistent_agent=True
    )
    await ctx.agent_operation("send", agent_id=child.workflow_id, input={})
    return await ctx.agent_operation("input")


@composition.workflow()
async def await_one(ctx, value):
    await start(ctx, value)
    return await ctx.agent_operation("input")


@composition.workflow()
async def after_reply(ctx):
    await start(ctx, "reply_then_fail")
    first = await ctx.agent_operation("input")
    second = await ctx.agent_operation("input")
    return [first, second]


@composition.workflow()
async def parked(ctx):
    await start(ctx, 1)
    spec = {"channel": "test.answer"}
    event = await ctx.agent_operation("input", human=spec)
    answer = await ctx.agent_operation("input", human=spec)
    return [event, answer]


@composition.workflow()
async def live_roster(ctx: WorkflowExecutionContext) -> None:
    child = await ctx.spawn_workflow(
        "agent_turns:worker", persistent_agent=True, description="Review worker"
    )
    await request_input("close", "Close worker")
    await stop_agent_tool().execute_workflow(ctx, {"agent_id": child.workflow_id})
    await request_input("finish", "Finish workflow")


@composition.workflow()
async def competing_sends(ctx):
    first = await start(ctx, 1)
    await ctx.agent_operation("input")
    agent_id = first["agent_id"]

    async def send(value):
        try:
            return await ctx.agent_operation(
                "send", agent_id=agent_id, input={"value": value}
            )
        except ActivityError as exc:
            return exc.error.message

    receipts = await asyncio.gather(send(2), send(3))
    event = await ctx.agent_operation("input")
    return [receipts, event, await ctx.agent_operation("drain")]
