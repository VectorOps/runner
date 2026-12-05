"""Persistent coding workflow with narrowly scoped research delegation."""

import connect
import pydantic

from vectorops.runner.api import composition, llm, tools
from vectorops.runner.runner.context import WorkflowExecutionContext
from vectorops.runner.workflows import context, prompts
from vectorops.runner.workflows.agent import agent_message, drain_agent_messages
from vectorops.runner.workflows.helper import WorkerTask
from vectorops.runner.workflows.tools import agent_tools, persistent_delegation_tools


@composition.workflow(
    name="Coding worker",
    description="Implement and test delegated tasks with context retained across turns.",
    kind="builtin.coding_worker",
    hidden=True,
    agent_task_schema=WorkerTask.model_json_schema(),
)
async def coding_worker(ctx: WorkflowExecutionContext) -> pydantic.JsonValue:
    prompt_context = await context.load_context()
    bindings = [*agent_tools(), *await persistent_delegation_tools("builtin:worker")]

    async def agent_events() -> list[connect.UserMessage]:
        return await drain_agent_messages(ctx)

    conversation = llm.LLM(
        "coding_worker",
        profile="medium",
        system_prompt=f"{prompts.CODING_WORKER}\n\n{prompt_context}",
        default_compaction=llm.Compaction(),
        agent_events=agent_events,
    )
    while True:
        task = await ctx.mailbox.receive("tasks")
        conversation.add_user_message(WorkerTask.model_validate(task.input).task)
        result = await _run_task(ctx, conversation, bindings)
        await ctx.agent.reply(task, result)


async def _run_task(
    ctx: WorkflowExecutionContext,
    conversation: llm.LLM,
    bindings: list[tools.ToolBinding],
) -> str:
    """Give the worker a chance to use outstanding helper results before it replies."""
    while True:
        response = await conversation.run(tools=bindings)
        agents = await ctx.agent_operation("list")
        assert isinstance(agents, list)
        events = await drain_agent_messages(ctx)
        if not events:
            if not any(
                isinstance(agent, dict) and agent.get("status") == "busy"
                for agent in agents
            ):
                return "\n".join(
                    block.text for block in response.content if block.type == "text"
                )
            choice = await ctx.agent_operation("input")
            assert isinstance(choice, dict) and choice["kind"] == "agent"
            events = [agent_message(choice["event"])]
        for event in events:
            conversation.add_message(event)
