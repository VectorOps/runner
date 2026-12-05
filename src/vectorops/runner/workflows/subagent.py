"""General-purpose persistent subagent owned by the coordinator."""

import pydantic

from vectorops.runner.api import composition, llm, tools
from vectorops.runner.runner.context import WorkflowExecutionContext
from vectorops.runner.workflows import context, prompts
from vectorops.runner.workflows.helper import WorkerTask
from vectorops.runner.workflows.tools import agent_tools


@composition.workflow(
    name="Subagent",
    description="Carry out delegated tasks with context retained across turns.",
    kind="builtin.coding_worker",
    hidden=True,
    agent_task_schema=WorkerTask.model_json_schema(),
)
async def subagent(ctx: WorkflowExecutionContext) -> pydantic.JsonValue:
    prompt_context = await context.load_context()
    bindings = [*agent_tools(), await tools.subagent_tool(["builtin:helper"])]
    conversation = llm.LLM(
        "subagent",
        profile="medium",
        system_prompt=f"{prompts.SUBAGENT}\n\n{prompt_context}",
        default_compaction=llm.Compaction(),
    )
    while True:
        task = await ctx.mailbox.receive("tasks")
        conversation.add_user_message(WorkerTask.model_validate(task.input).task)
        response = await conversation.run(tools=bindings)
        await ctx.agent.reply(
            task,
            "\n".join(block.text for block in response.content if block.type == "text"),
        )
