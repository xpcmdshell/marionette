"""Use Marionette with the OpenAI Agents SDK."""

import asyncio
import os

from agents import Agent, OpenAIChatCompletionsModel, RunConfig, Runner
from openai import AsyncOpenAI

from marionette import Pyodide, Runtime, ToolConfig
from marionette.integrations.openai_agents import openai_tools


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
        agent = Agent(
            name="On-call analyst",
            model=OpenAIChatCompletionsModel(
                model=os.environ["OPENAI_MODEL"],
                openai_client=client,
            ),
            instructions=python.instructions,
            tools=openai_tools(python),
        )
        run = await Runner.run(agent, QUESTION, run_config=RunConfig(tracing_disabled=True))
        print(run.final_output)


if __name__ == "__main__":
    asyncio.run(main())
