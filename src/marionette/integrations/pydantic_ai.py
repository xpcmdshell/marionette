"""Pydantic AI function tools with session instructions."""

from typing import Annotated, Any

from pydantic import Field
from pydantic_ai import FunctionToolset, Tool

from marionette.agent_tool import _CODE_DESCRIPTION, CodeExecutionTool
from marionette.guest import encode_wire

from ._shared import Source, tools_for
from ._shared import Tool as SessionTool


def _pydantic_tool(tool: SessionTool) -> Tool:
    # Tool.from_schema skips validation. Typed handlers let Pydantic AI reject
    # invalid arguments before dispatch and ask the model to correct the call.
    if isinstance(tool, CodeExecutionTool):

        async def execute(
            *, code: Annotated[str, Field(description=_CODE_DESCRIPTION)]
        ) -> dict[str, Any]:
            return encode_wire(await tool.call(code=code))

        return Tool(execute, name=tool.name, description=tool.description, sequential=True)

    return Tool(tool.call, name=tool.name, description=tool.description, sequential=True)


def code_toolset(source: Source) -> FunctionToolset:
    """Bind sequential execution and the session guide to an agent's toolset."""
    tools = [_pydantic_tool(tool) for tool in tools_for(source)]
    return FunctionToolset(tools, instructions=source.instructions)
