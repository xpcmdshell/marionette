"""Native function tools for the OpenAI Agents SDK."""

import json

from agents import FunctionTool, RunContextWrapper
from agents import Tool as AgentTool

from ._shared import InvalidToolArguments, Source, Tool, invoke, tools_for


def _function_tool(tool: Tool) -> FunctionTool:
    async def call(context: RunContextWrapper, arguments: str) -> str:
        # Chat Completions can omit the JSON object for a zero-argument call.
        try:
            payload = json.loads(arguments) if arguments else {}
        except json.JSONDecodeError:
            return f"{tool.name} expects a JSON object."

        try:
            result = await invoke(tool, payload)
        except InvalidToolArguments as exc:
            return str(exc)
        return json.dumps(result)

    return FunctionTool(
        name=tool.name,
        description=tool.description or "",
        params_json_schema=tool.input_schema,
        on_invoke_tool=call,
    )


def openai_tools(source: Source) -> list[AgentTool]:
    """Pair these tools with source.instructions on the SDK agent."""
    return [_function_tool(tool) for tool in tools_for(source)]
