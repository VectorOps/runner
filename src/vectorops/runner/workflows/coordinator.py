"""User-facing delegation without repository tools."""

import connect
import pydantic

from vectorops.runner.api import composition, llm
from vectorops.runner.api.inbox import Inbox
from vectorops.runner.presentation import PresentationOption, WorkflowPresentation
from vectorops.runner.runner.context import WorkflowExecutionContext
from vectorops.runner.workflows import prompts
from vectorops.runner.workflows.agent import (
    drain_agent_messages,
    next_chat_or_agent_message,
)
from vectorops.runner.workflows.tools import coordinator_delegation_tools


@composition.workflow(
    name="Coding coordinator",
    description="Delegate tasks to one-shot workflows or persistent subagents and report their findings.",
    kind="builtin.coordinator",
    version=2,
    presentation=WorkflowPresentation(options=[PresentationOption.HIDE_SUBWORKFLOWS]),
)
async def coordinator(ctx: WorkflowExecutionContext) -> pydantic.JsonValue:
    bindings = await coordinator_delegation_tools(ctx)

    async def agent_events() -> list[connect.UserMessage]:
        return await drain_agent_messages(ctx)

    conversation = llm.LLM(
        "coordinator",
        profile="strong",
        system_prompt=prompts.COORDINATOR,
        default_compaction=llm.Compaction(),
        inbox=Inbox("steer", workflow_id=ctx.workflow.id),
        agent_events=agent_events,
    )
    while True:
        conversation.add_message(await next_chat_or_agent_message(ctx))
        await conversation.run(tools=bindings)
