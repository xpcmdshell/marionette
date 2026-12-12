"""Use Marionette with the GitHub Copilot SDK."""

import asyncio
import os

from copilot import CopilotClient, PermissionHandler
from copilot.generated.session_events import AssistantMessageData

from marionette import Pyodide, Runtime, ToolConfig
from marionette.integrations.copilot import copilot_tools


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
    async with Runtime(tools=tools) as app, app.agent_session(executor=Pyodide()) as python:
        registered = copilot_tools(python)
        async with (
            CopilotClient() as client,
            await client.create_session(
                model=os.environ["COPILOT_MODEL"],
                tools=registered,
                # Restrict the Copilot session to Marionette's tools only.
                available_tools=[tool.name for tool in registered],
                on_permission_request=PermissionHandler.approve_all,
                system_message={"mode": "append", "content": python.instructions},
            ) as chat,
        ):
            reply = await chat.send_and_wait(QUESTION)
            if reply is None or not isinstance(reply.data, AssistantMessageData):
                raise RuntimeError("Copilot did not return an assistant message")
            print(reply.data.content)


if __name__ == "__main__":
    asyncio.run(main())
