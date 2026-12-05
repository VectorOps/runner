"""Non-interactive helper for narrowly scoped research and evidence collection."""

from typing import Annotated

import pydantic

from vectorops.runner.api import composition, llm, tools
from vectorops.runner.api.configuration import get_config
from vectorops.runner.runner.context import WorkflowExecutionContext
from vectorops.runner.workflows import context, prompts, settings
from vectorops.runner.workflows.tools import default_collections

Task = Annotated[str, pydantic.Field(min_length=1, max_length=65536, pattern=r"\S")]


class WorkerTask(pydantic.BaseModel):
    model_config = pydantic.ConfigDict(extra="forbid")
    task: Task


@composition.workflow(
    name="Helper",
    description=(
        "Cost-efficient helper for bounded read-only research, summaries, comparisons, "
        "test planning, and error triage. Supply exact instructions and a deliverable. "
        "Validate its evidence and interpretations; do not delegate file changes."
    ),
    kind="builtin.helper",
)
async def helper(ctx: WorkflowExecutionContext, task: Task) -> pydantic.JsonValue:
    """Run one delegated task without interactive input or recursive delegation."""
    conversation, bindings, options = await _setup(ctx)
    return await _turn(conversation, bindings, options, task)


@composition.workflow(
    name="Persistent helper",
    description="Read-only research and review with context retained across tasks.",
    kind="builtin.worker",
    agent_task_schema=WorkerTask.model_json_schema(),
)
async def worker(ctx: WorkflowExecutionContext) -> pydantic.JsonValue:
    """Retain a helper conversation across tasks from its owning workflow."""
    conversation, bindings, options = await _setup(ctx)
    while True:
        task = await ctx.mailbox.receive("tasks")
        text = WorkerTask.model_validate(task.input).task
        await ctx.agent.reply(task, await _turn(conversation, bindings, options, text))


async def _setup(
    ctx: WorkflowExecutionContext,
) -> tuple[llm.LLM, list[tools.ToolBinding], settings.HelperSettings]:
    defaults = settings.Settings.model_validate(
        await get_config(ctx, "workflows.defaults", {}, model=settings.Settings)
    )
    options = settings.HelperSettings.model_validate(
        await get_config(ctx, "workflows.helper", {}, model=settings.HelperSettings)
    )
    prompt_context = await context.load_context()
    bindings = await tools.load_collection(
        options.tool_collection, defaults=default_collections([])
    )
    conversation = llm.LLM(
        "helper",
        options.llm_overrides(defaults),
        system_prompt=options.compose_prompt(prompts.HELPER, prompt_context),
    )
    return conversation, bindings, options


async def _turn(
    conversation: llm.LLM,
    bindings: list[tools.ToolBinding],
    options: settings.HelperSettings,
    task: str,
) -> str:
    conversation.add_user_message(task)
    response = await conversation.run(tools=bindings, max_rounds=options.max_rounds)
    return "\n".join(block.text for block in response.content if block.type == "text")
