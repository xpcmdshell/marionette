"""Native tools for the GitHub Copilot SDK."""

import json

from copilot.tools import Tool, ToolInvocation, ToolResult

from ._shared import Source, invoke, tools_for
from ._shared import Tool as SessionTool


def _copilot_tool(tool: SessionTool) -> Tool:
    async def call(request: ToolInvocation) -> ToolResult:
        arguments = {} if request.arguments is None else request.arguments
        result = await invoke(tool, arguments)
        events = result.pop("events", None)
        error = result.get("error")
        return ToolResult(
            text_result_for_llm=json.dumps(result),
            result_type="success" if result["status"] in {"ok", "reset"} else "failure",
            error=json.dumps(error) if error else None,
            session_log=f"Marionette run status={result['status']}",
            tool_telemetry={"marionette_event_count": len(events)} if events is not None else None,
        )

    return Tool(
        name=tool.name,
        description=tool.description or "",
        parameters=tool.input_schema,
        handler=call,
    )


def copilot_tools(source: Source) -> list[Tool]:
    """Bind tools without changing the application's Copilot permission policy."""
    return [_copilot_tool(tool) for tool in tools_for(source)]
