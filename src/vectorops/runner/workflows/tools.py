"""Default named collections for standard workflows and compatibility helpers."""

import pydantic

from vectorops.runner.api import composition, definitions, tools
import vectorops.runner.api.builtin_tools.agents as agent_tools_api
from vectorops.runner.api.builtin_tools.subworkflows import (
    SubworkflowConfig,
    SubworkflowTool,
)
from vectorops.runner.api.configuration import get_config
from vectorops.runner.api.tools import list_files_tool as list_files_tool
from vectorops.runner.runner.activity_context import ActivityExecutionContext
from vectorops.runner.runner.context import WorkflowExecutionContext
from vectorops.runner.workflows.settings import AgentSettings


def default_collections(
    agents: list[str],
    *,
    include_mcp: bool = True,
    include_web_fetch: bool = True,
) -> dict[str, tools.ToolCollection]:
    helper = ["read_file", "list_files", "exec", "poll_process"]
    agent = [
        *helper,
        "write_stdin",
        "kill_process",
        "list_processes",
        "apply_patch",
        "update_plan",
    ]
    if agents:
        agent.append("run_agent")
    if include_mcp:
        agent.append("mcp")
    if include_web_fetch:
        agent.append("web_fetch")
    return {
        "helper": tools.ToolCollection(tools=helper),
        "agent": tools.ToolCollection(
            tools=agent,
            config={"run_agent": {"references": list(agents)}} if agents else {},
        ),
    }


def helper_tools() -> list[tools.ToolBinding]:
    """No patching or delegation; exec remains governed by normal approval policy."""
    return [
        tools.read_file_tool(),
        list_files_tool(),
        tools.exec_tool(),
        tools.poll_process_tool(),
    ]


def agent_tools() -> list[tools.ToolBinding]:
    return [
        *helper_tools(),
        tools.write_stdin_tool(),
        tools.kill_process_tool(),
        tools.list_processes_tool(),
        tools.apply_patch_tool(),
        tools.update_plan_tool(),
    ]


class DelegationCatalog(pydantic.BaseModel):
    one_shot: list[definitions.WorkflowDescriptor]
    persistent: list[definitions.WorkflowDescriptor]


@composition.activity_wrapper(kind="coordinator.describe", version=1)
async def _delegation_catalog(
    call: composition.ActivityCall, one_shot: list[str], persistent: list[str]
) -> DelegationCatalog:
    resolver = composition.workflow_context().project.resolver

    async def describe(
        references: list[str], *, persistent: bool
    ) -> list[definitions.WorkflowDescriptor]:
        result = []
        for reference in references:
            try:
                descriptor = await resolver.describe(reference)
                if persistent:
                    descriptor.preflight_agent_start()
                elif descriptor.agent_task_schema is not None:
                    continue
            except (FileNotFoundError, ImportError, SyntaxError, TypeError, ValueError):
                continue
            result.append(descriptor)
        return result

    async def invoke(ctx: ActivityExecutionContext) -> pydantic.JsonValue:
        return DelegationCatalog(
            one_shot=await describe(one_shot, persistent=False),
            persistent=await describe(persistent, persistent=True),
        ).model_dump(mode="json")

    return DelegationCatalog.model_validate(
        await call.run(
            input={"one_shot": list(one_shot), "persistent": list(persistent)},
            invoke=invoke,
        )
    )


async def coordinator_delegation_tools(
    ctx: WorkflowExecutionContext,
) -> list[tools.ToolBinding]:
    """Configure references without allowing the coordinator to load repository tools."""
    base = "tools.collections.coordinator.config"
    default_agents = await get_config(
        ctx, "workflows.agent.agents", list(AgentSettings().agents)
    )
    one_shot = await get_config(ctx, f"{base}.run_agent.references", default_agents)
    persistent = await get_config(
        ctx, f"{base}.start_agent.references", ["builtin:subagent"]
    )
    catalog = await _delegation_catalog(
        (
            []
            if one_shot == []
            else SubworkflowConfig.model_validate({"references": one_shot}).references
        ),
        (
            []
            if persistent == []
            else SubworkflowConfig.model_validate({"references": persistent}).references
        ),
    )
    bindings: list[tools.ToolBinding] = []
    if catalog.persistent:
        bindings.extend(
            [
                agent_tools_api.start_agent_binding(
                    tuple(descriptor.reference for descriptor in catalog.persistent),
                    catalog.persistent,
                ),
                agent_tools_api.send_agent_tool(),
                agent_tools_api.list_agents_tool(),
                agent_tools_api.stop_agent_tool(),
            ]
        )
    if catalog.one_shot:
        bindings.append(
            SubworkflowTool(catalog.one_shot, name="run_agent", approval=None)
        )
    return bindings
