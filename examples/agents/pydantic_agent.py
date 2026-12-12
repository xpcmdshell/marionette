"""Use Marionette with Pydantic AI."""

import asyncio
import os

from openai import AsyncOpenAI
from pydantic_ai import Agent
from pydantic_ai.models.openai import OpenAIChatModel
from pydantic_ai.providers.openai import OpenAIProvider

from marionette import Pyodide, Runtime, ToolConfig
from marionette.integrations.pydantic_ai import code_toolset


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


async def main() -> None:
    tools = ToolConfig.local([fetch_incidents, get_runbook])
    async with (
        AsyncOpenAI() as client,
        Runtime(tools=tools) as app,
        app.agent_session(executor=Pyodide()) as python,
    ):
        model = OpenAIChatModel(
            os.environ["OPENAI_MODEL"],
            provider=OpenAIProvider(openai_client=client),
        )
        agent = Agent(model, toolsets=[code_toolset(python)])
        reply = await agent.run(QUESTION)
        print(reply.output)


if __name__ == "__main__":
    asyncio.run(main())
