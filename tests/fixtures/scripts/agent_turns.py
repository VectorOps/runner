import asyncio
import json

from vectorops.runner.api import composition
from vectorops.runner.api.builtin_tools.agents import (
    list_agents_tool,
    send_agent_tool,
    stop_agent_tool,
)
from vectorops.runner.runner.errors import ActivityError


@composition.workflow()
async def worker(ctx):
    total = 0
    while True:
        task = await ctx.mailbox.receive("tasks")
        value = task.input["value"]
        if value == "fail":
            raise ValueError("private exception details")
        if value == "block":
            await asyncio.Event().wait()
        if value == "reply_then_fail":
            await ctx.agent.reply(task, 7)
            raise ValueError("after a committed reply")
        total += value
        await ctx.agent.reply(task, total)


async def start(ctx, value, **kwargs):
    child = await ctx.spawn_workflow(
        "agent_turns:worker", persistent_agent=True, **kwargs
    )
    return await ctx.agent_operation(
        "send", agent_id=child.workflow_id, input={"value": value}
    )


@composition.workflow()
async def two_turns(ctx):
    first = await start(ctx, 2, description="counter")
    event1 = await ctx.agent_operation("input")
    agent = {"agent_id": first["agent_id"]}
    status = await list_agents_tool().execute_workflow(ctx, {})
    followup = await send_agent_tool().execute_workflow(
        ctx, {**agent, "input": {"value": 3}}
    )
    event2 = await ctx.agent_operation("input")
    stopped = await stop_agent_tool().execute_workflow(ctx, agent)
    return [
        event1,
        event2,
        json.loads(status.content[0].text),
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
