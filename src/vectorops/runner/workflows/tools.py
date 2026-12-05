"""Default named collections for standard workflows and compatibility helpers."""

from vectorops.runner.api import tools
import vectorops.runner.api.builtin_tools.agents as agent_tools_api
from vectorops.runner.api.tools import list_files_tool as list_files_tool


def default_collections(
    agents: list[str],
    *,
    include_mcp: bool = True,
    include_web_fetch: bool = True,
    persistent_agents: tuple[str, ...] = (),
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
    if persistent_agents:
        agent.extend(("start_agent", "send_agent", "list_agents", "stop_agent"))
    if include_mcp:
        agent.append("mcp")
    if include_web_fetch:
        agent.append("web_fetch")
    return {
        "helper": tools.ToolCollection(tools=helper),
        "agent": tools.ToolCollection(
            tools=agent,
            config={
                **({"run_agent": {"references": list(agents)}} if agents else {}),
                **(
                    {"start_agent": {"references": list(persistent_agents)}}
                    if persistent_agents
                    else {}
                ),
            },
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


async def persistent_delegation_tools(reference: str) -> list[tools.ToolBinding]:
    """Expose only the lifecycle tools, with a single allowed worker definition."""
    return [
        await agent_tools_api.start_agent_tool(
            agent_tools_api.StartAgentConfig(references=[reference])
        ),
        agent_tools_api.send_agent_tool(),
        agent_tools_api.list_agents_tool(),
        agent_tools_api.stop_agent_tool(),
    ]
