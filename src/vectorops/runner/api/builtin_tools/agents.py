"""Model-facing tools for an owned persistent child."""

import json
from typing import Optional
from uuid import UUID

import connect
import pydantic

from vectorops.runner.api import tool_contracts as tools
from vectorops.runner.api.tool_registry import register_tool
from vectorops.runner.api.builtin_tools.subworkflows import SubworkflowConfig
from vectorops.runner.runner import context, errors


class Arguments(pydantic.BaseModel):
    model_config = pydantic.ConfigDict(extra="forbid", hide_input_in_errors=True)


class Start(Arguments):
    reference: str
    input: dict[str, pydantic.JsonValue]
    label: Optional[str] = pydantic.Field(default=None, max_length=120, min_length=1)
    worktree_id: Optional[UUID] = None


class Owned(Arguments):
    agent_id: str


class Send(Owned):
    input: dict[str, pydantic.JsonValue]


class AgentTool(tools.WorkflowToolBinding):
    def __init__(
        self,
        name: str,
        description: str,
        arguments: type[Arguments],
        references: tuple[str, ...] = (),
    ) -> None:
        self.name = name
        self.arguments = arguments
        self.references = references
        schema = arguments.model_json_schema()
        if references:
            schema["properties"]["reference"]["enum"] = list(references)
        self._definition = connect.ToolSpec.external(
            name=name, description=description, input_schema=schema
        )

    @property
    def definition(self) -> connect.ToolSpec:
        return self._definition.model_copy(deep=True)

    @property
    def version(self) -> int:
        return 1

    @property
    def approval(self) -> Optional[tools.ToolApproval]:
        return None

    def parse(self, arguments: dict[str, pydantic.JsonValue]) -> Arguments:
        parsed = self.arguments.model_validate(arguments)
        if isinstance(parsed, Start) and parsed.reference not in self.references:
            raise tools.ToolExecutionError(
                "workflow is not an allowed persistent agent"
            )
        return parsed

    def validate(self, arguments: dict[str, pydantic.JsonValue]) -> None:
        self.parse(arguments)

    async def execute_workflow(
        self,
        ctx: context.WorkflowExecutionContext,
        arguments: dict[str, pydantic.JsonValue],
    ) -> tools.ToolResponse:
        parsed = self.parse(arguments)
        result: pydantic.JsonValue
        try:
            if isinstance(parsed, Start):
                child = await ctx.spawn_workflow(
                    parsed.reference,
                    description=parsed.label,
                    worktree_id=parsed.worktree_id,
                    persistent_agent=True,
                )
                result = await ctx.agent_operation(
                    "send", agent_id=child.workflow_id, input=parsed.input
                )
            elif isinstance(parsed, Send):
                result = await ctx.agent_operation(
                    "send", agent_id=parsed.agent_id, input=parsed.input
                )
            elif isinstance(parsed, Owned):
                spawn = await ctx.agent_operation("resolve", agent_id=parsed.agent_id)
                assert isinstance(spawn, str)
                outcome = (
                    await ctx.cancel_workflows(
                        [
                            context.ChildWorkflowHandle(
                                ctx.workflow.id, parsed.agent_id, spawn
                            )
                        ],
                        reason="Stopped by parent agent",
                    )
                )[0]
                result = {
                    "agent_id": parsed.agent_id,
                    "status": "closed",
                    "outcome": outcome.kind,
                }
            else:
                result = {"agents": await ctx.agent_operation("list")}
        except errors.ActivityError as exc:
            raise tools.ToolExecutionError(exc.error.message) from exc
        return tools.ToolResponse(content=[connect.TextBlock(text=json.dumps(result))])


class StartAgentConfig(SubworkflowConfig):
    references: list[str] = pydantic.Field(
        default_factory=lambda: ["builtin:worker"], min_length=1
    )


@register_tool("start_agent", config=StartAgentConfig)
def start_agent_tool(config: SubworkflowConfig) -> AgentTool:
    return AgentTool(
        "start_agent",
        "Start a persistent child and accept its initial task. Results arrive separately as child events.",
        Start,
        tuple(config.references),
    )


@register_tool("send_agent")
def send_agent_tool() -> AgentTool:
    return AgentTool(
        "send_agent",
        "Accept a new task for an idle persistent child. Does not wait for a result.",
        Send,
    )


@register_tool("list_agents")
def list_agents_tool() -> AgentTool:
    return AgentTool(
        "list_agents", "List persistent children and their current status.", Arguments
    )


@register_tool("stop_agent")
def stop_agent_tool() -> AgentTool:
    return AgentTool(
        "stop_agent",
        "Stop and close an owned persistent child, even when idle. A closed child cannot accept new tasks.",
        Owned,
    )
