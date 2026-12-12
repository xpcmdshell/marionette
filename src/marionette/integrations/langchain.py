"""Async LangChain and Deep Agents middleware."""

from collections.abc import Awaitable, Callable
from typing import Any

from langchain.agents.middleware import AgentMiddleware, ModelRequest, ModelResponse
from langchain_core.messages import SystemMessage
from langchain_core.tools import StructuredTool, ToolException

from ._shared import InvalidToolArguments, Source, Tool, invoke, tools_for


class _MarionetteTool(StructuredTool):
    def _to_args_and_kwargs(
        self, tool_input: str | dict[str, Any], tool_call_id: str | None
    ) -> tuple[tuple[str, ...], dict[str, Any]]:
        # Keep the model's arguments separate from LangChain's own _arun
        # parameters (self, config, run_manager) until invoke validates them.
        return (), {"arguments": tool_input}


def _structured_tool(tool: Tool) -> StructuredTool:
    async def call(arguments: object) -> dict[str, Any]:
        try:
            return await invoke(tool, arguments)
        except InvalidToolArguments as exc:
            raise ToolException(str(exc)) from exc

    return _MarionetteTool.from_function(
        coroutine=call,
        name=tool.name,
        description=tool.description,
        args_schema=tool.input_schema,
        handle_tool_error=True,
    )


class CodeMode(AgentMiddleware):
    """Add Marionette tools and instructions to the agent running this middleware."""

    def __init__(self, source: Source) -> None:
        self.instructions = source.instructions
        self.tools = [_structured_tool(tool) for tool in tools_for(source)]

    async def awrap_model_call(
        self,
        request: ModelRequest,
        handler: Callable[[ModelRequest], Awaitable[ModelResponse]],
    ) -> ModelResponse:
        message = request.system_message
        if message is None:
            message = SystemMessage(content=self.instructions)
        elif isinstance(message.content, str):
            message = message.model_copy(
                update={"content": f"{message.content}\n\n{self.instructions}"}
            )
        else:
            block = {"type": "text", "text": "\n\n" + self.instructions}
            message = message.model_copy(update={"content": [*message.content, block]})
        return await handler(request.override(system_message=message))
