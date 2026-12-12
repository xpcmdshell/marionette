"""Use Marionette with Deep Agents (LangChain middleware)."""

import asyncio
import os

from deepagents import create_deep_agent
from langchain_openai import ChatOpenAI

from marionette import Pyodide, Runtime, ToolConfig
from marionette.integrations.langchain import CodeMode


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
    model = ChatOpenAI(model=os.environ["OPENAI_MODEL"])
    tools = ToolConfig.local([fetch_incidents, get_runbook])
    async with Runtime(tools=tools) as app, app.agent_session(executor=Pyodide()) as python:
        agent = create_deep_agent(model=model, middleware=[CodeMode(python)])
        result = await agent.ainvoke({"messages": [("user", QUESTION)]})
        print(result["messages"][-1].text)


if __name__ == "__main__":
    asyncio.run(main())
