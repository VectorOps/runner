"""Model-facing tools for an owned persistent child."""

from collections.abc import Sequence
import json
from typing import Optional
from uuid import UUID

import connect
import pydantic

from vectorops.runner.api import composition as c, definitions, tool_contracts as tools
from vectorops.runner.api.tool_registry import register_tool
from vectorops.runner.api.builtin_tools.subworkflows import SubworkflowConfig
from vectorops.runner.runner.activity_context import ActivityExecutionContext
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
        descriptors: Sequence[definitions.WorkflowDescriptor] = (),
    ) -> None:
        self.name = name
        self.arguments = arguments
        self.references = references
        self._descriptors = {
            descriptor.reference: descriptor for descriptor in descriptors
        }
        schema = arguments.model_json_schema()
        if references:
            schema["properties"]["reference"]["enum"] = list(references)
        if self._descriptors:
            catalog = [
                {
                    "reference": descriptor.reference,
                    "description": descriptor.description,
                    "agent_task_schema": descriptor.agent_task_schema,
                }
                for descriptor in descriptors
                if descriptor.agent_task_schema is not None
            ]
            description += " Persistent worker task contracts: " + json.dumps(
                catalog, sort_keys=True
            )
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
        if isinstance(parsed, Start) and self._descriptors:
            try:
                self._descriptors[parsed.reference].preflight_agent_task(parsed.input)
            except ValueError as exc:
                raise tools.ToolExecutionError(str(exc)) from exc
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
                descriptor = self._descriptors.get(parsed.reference)
                child = await ctx.spawn_workflow(
                    parsed.reference,
                    description=parsed.label,
                    worktree_id=parsed.worktree_id,
                    persistent_agent=True,
                    agent_task_schema=(
                        None if descriptor is None else descriptor.agent_task_schema
                    ),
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


@c.activity_wrapper(kind="agent.describe", version=1)
async def _describe_agents(
    call: c.ActivityCall, references: Sequence[str]
) -> list[definitions.WorkflowDescriptor]:
    resolver = c.workflow_context().project.resolver

    async def invoke(ctx: ActivityExecutionContext) -> pydantic.JsonValue:
        return [
            (await resolver.describe(reference)).model_dump(mode="json")
            for reference in references
        ]

    snapshot = await call.run(input={"references": list(references)}, invoke=invoke)
    return pydantic.TypeAdapter(list[definitions.WorkflowDescriptor]).validate_python(
        snapshot
    )


@register_tool("start_agent", config=StartAgentConfig)
async def start_agent_tool(config: SubworkflowConfig) -> AgentTool:
    ctx = c.workflow_context()
    references = tuple(config.references)
    descriptors = (
        await _describe_agents(references)
        if ctx.workflow.agent_contract_version == 1
        else []
    )
    return start_agent_binding(references, descriptors)


def start_agent_binding(
    references: tuple[str, ...], descriptors: Sequence[definitions.WorkflowDescriptor]
) -> AgentTool:
    return AgentTool(
        "start_agent",
        "Start a persistent child and submit its initial task. It retains its state "
        "between tasks. Use send_agent with the returned agent_id for follow-ups. "
        "Results arrive separately as child events.",
        Start,
        references,
        descriptors,
    )


@register_tool("send_agent")
def send_agent_tool() -> AgentTool:
    return AgentTool(
        "send_agent",
        "Submit a follow-up task to an idle persistent child by agent_id. "
        "The same child continues with its retained state. Does not wait for a result.",
        Send,
    )


@register_tool("list_agents")
def list_agents_tool() -> AgentTool:
    return AgentTool(
        "list_agents",
        "List owned persistent children with their IDs and workflow status. Use an ID from this list with send_agent or stop_agent.",
        Arguments,
    )


@register_tool("stop_agent")
def stop_agent_tool() -> AgentTool:
    return AgentTool(
        "stop_agent",
        "Stop and close an owned persistent child by its agent_id from list_agents. This also stops its children. A closed child cannot accept new tasks.",
        Owned,
    )
