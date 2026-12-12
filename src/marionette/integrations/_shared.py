from __future__ import annotations

from typing import Any

from marionette.agent_tool import AgentSession, CodeExecutionTool, ResetSessionTool
from marionette.guest import encode_wire

type Source = AgentSession | CodeExecutionTool
type Tool = CodeExecutionTool | ResetSessionTool


class InvalidToolArguments(ValueError):
    """The model supplied arguments that do not match the tool's schema."""


def tools_for(source: Source) -> tuple[Tool, ...]:
    if isinstance(source, AgentSession):
        return source.as_tools()
    if isinstance(source, CodeExecutionTool):
        return (source,)
    raise TypeError(
        f"Expected an AgentSession or CodeExecutionTool, got {type(source).__name__}. "
        "Pass runtime.agent_session(...) or session.as_tool()."
    )


async def invoke(tool: Tool, arguments: object) -> dict[str, Any]:
    # Some frameworks publish JSON Schema without validating tool calls against it.
    if isinstance(tool, CodeExecutionTool):
        if (
            not isinstance(arguments, dict)
            or arguments.keys() != {"code"}
            or not isinstance(arguments["code"], str)
        ):
            raise InvalidToolArguments(f"{tool.name} expects only a 'code' string")
        result = await tool.call(code=arguments["code"])
    else:
        if arguments != {}:
            raise InvalidToolArguments(f"{tool.name} takes no arguments")
        result = await tool.call()
    return encode_wire(result)
