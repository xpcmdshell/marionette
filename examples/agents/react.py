"""Use Marionette in a plain Chat Completions tool loop without an agent framework."""

import asyncio
import json
import os

from openai import AsyncOpenAI
from openai.types.chat import ChatCompletionFunctionToolParam, ChatCompletionMessageParam

from marionette import AgentSession, Pyodide, Runtime, ToolConfig


async def fetch_incidents() -> list[dict[str, str | int]]:
    """Return recent incident records for the current shift."""
    return [
        {"service": "checkout", "minutes": 18, "summary": "cart cache misses"},
        {"service": "search", "minutes": 25, "summary": "index lag"},
        {"service": "checkout", "minutes": 33, "summary": "retry storm"},
    ]


async def get_runbook(service: str) -> dict[str, str]:
    """Look up the owning team and escalation channel for a service."""
    runbooks = {
        "checkout": {"owner": "payments", "channel": "#oncall-payments"},
        "search": {"owner": "discovery", "channel": "#oncall-search"},
    }
    return runbooks[service]


QUESTION = (
    "Which service lost the most minutes this shift, and who owns it? "
    "Save a short summary as an artifact named handoff.json."
)


async def run_loop(client: AsyncOpenAI, python: AgentSession, question: str) -> str:
    tools = {tool.name: tool for tool in python.as_tools()}
    definitions: list[ChatCompletionFunctionToolParam] = [
        {
            "type": "function",
            "function": {
                "name": tool.name,
                "description": tool.description or "",
                "parameters": tool.input_schema,
            },
        }
        for tool in tools.values()
    ]
    messages: list[ChatCompletionMessageParam] = [
        {"role": "system", "content": python.instructions},
        {"role": "user", "content": question},
    ]

    while True:
        completion = await client.chat.completions.create(
            model=os.environ["OPENAI_MODEL"],
            messages=messages,
            tools=definitions,
        )
        message = completion.choices[0].message
        if not message.tool_calls:
            if not message.content:
                raise RuntimeError("Model returned neither a tool call nor a final answer")
            return message.content

        messages.append(message.model_dump(exclude_none=True))
        for call in message.tool_calls:
            if call.type != "function":
                raise ValueError(f"Unexpected tool call type: {call.type}")
            tool = tools.get(call.function.name)
            if tool is None:
                output = f"Unknown tool: {call.function.name}"
            else:
                try:
                    raw = call.function.arguments
                    args = json.loads(raw) if raw else {}
                    result = await tool.call(**args)
                except (json.JSONDecodeError, TypeError) as exc:
                    output = f"Invalid arguments for {tool.name}: {exc}"
                else:
                    output = json.dumps(result, default=str)
            messages.append({"role": "tool", "tool_call_id": call.id, "content": output})


async def main() -> None:
    tools = ToolConfig.local([fetch_incidents, get_runbook])
    async with (
        AsyncOpenAI() as client,
        Runtime(tools=tools) as app,
        app.agent_session(executor=Pyodide()) as python,
    ):
        print(await run_loop(client, python, QUESTION))


if __name__ == "__main__":
    asyncio.run(main())
