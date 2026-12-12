# Agent framework integrations

[Documentation](README.md) · [Install extras](getting-started.md#install) · [Runnable examples](../examples/README.md)

Marionette plugs into existing agent frameworks as a tool (or middleware/toolset) rather than replacing your model client or conversation loop. Your agent calls `python_code`, and the Python it writes can call your application functions through `tools.*`.

## Exposing application functions

Pass ordinary Python functions directly to `ToolConfig.local`. You don't need a decorator unless you want to override metadata; Marionette uses each function's signature and docstring for tool discovery:

```python
from marionette import Pyodide, Runtime, ToolConfig


def get_runbook(service: str) -> dict[str, str]:
    """Look up the team that owns a service."""
    owners = {"checkout": "payments", "search": "discovery"}
    return {"owner": owners[service]}


tools = ToolConfig.local([get_runbook])
```

Passing a list puts functions under `tools.app`, so inside the interpreter the agent writes:

```python
runbook = await tools.app.get_runbook(service="checkout")
runbook["owner"]  # "payments"
```

Even synchronous Python functions are called with `await` inside the interpreter, and they always execute in your host application process rather than inside Pyodide.

To test the setup locally without calling an LLM (requires [Deno](https://deno.com/) on `PATH`):

```python
async with Runtime(tools=tools) as app, app.agent_session(executor=Pyodide()) as python:
    execute, reset = python.as_tools()
    reply = await execute(code='await tools.app.get_runbook(service="checkout")')
    print(reply["value"])  # {'owner': 'payments'}
```

## Framework adapters

Keep one `Runtime` per workspace and open one `AgentSession` per conversation. Inside that `async with` block, hand the session to the adapter for your framework (assuming you already have a `model` and a user `question`):

### LangChain and Deep Agents

Install `marionette[langchain]`:

```python
from deepagents import create_deep_agent
from marionette.integrations.langchain import CodeMode

agent = create_deep_agent(model=model, middleware=[CodeMode(python)])
result = await agent.ainvoke({"messages": [("user", question)]})
print(result["messages"][-1].text)
```

`CodeMode` works with both Deep Agents' `create_deep_agent` and LangChain's `create_agent`. It registers Marionette's tools and appends the interpreter usage instructions to the system prompt automatically. Use async invocation (`ainvoke` or `astream`).

### Pydantic AI

Install `marionette[pydantic-ai]`:

```python
from pydantic_ai import Agent
from marionette.integrations.pydantic_ai import code_toolset

agent = Agent(model, toolsets=[code_toolset(python)])
reply = await agent.run(question)
```

`code_toolset` bundles both the tools and the interpreter instructions. When connecting to a hosted satellite instead of running locally, open `client.agent_session()` and pass it to `code_toolset` the same way.

### OpenAI Agents SDK

Install `marionette[openai-agents]`:

```python
from agents import Agent, Runner
from marionette.integrations.openai_agents import openai_tools

agent = Agent(
    name="Analyst",
    model=model,
    tools=openai_tools(python),
    instructions=python.instructions,
)
reply = await Runner.run(agent, question)
```

### GitHub Copilot SDK

Install `marionette[copilot]`:

```python
from marionette.integrations.copilot import copilot_tools

registered = copilot_tools(python)
async with await client.create_session(
    model=model,
    tools=registered,
    available_tools=[tool.name for tool in registered],
    system_message={"mode": "append", "content": python.instructions},
    on_permission_request=check_permission,
) as chat:
    reply = await chat.send_and_wait(question)
```

Your application stays in charge of Copilot's permission handler and tool allowlist (passing `available_tools` restricts the session to only the tools you registered). If you enable `include_events=True` on the session or borrowed tool, the adapter reports the event count in `tool_telemetry` instead of dumping the raw event log into model context.

For a complete Copilot walkthrough with CLI/HTTP providers, audit logging, and hosted Redis support, see [`examples/copilot_sdk_agent/`](../examples/copilot_sdk_agent/README.md).

### Custom model loop

If you aren't using an agent framework, `python.as_tools()` returns framework-neutral `CodeExecutionTool` and `ResetSessionTool` objects with `.name`, `.description`, `.input_schema`, and `.call(...)`, alongside `python.instructions`. See [`examples/agents/react.py`](../examples/agents/react.py) for a working Chat Completions loop.

## Controlling session resets

All four adapters accept either an `AgentSession` or a borrowed `CodeExecutionTool` from `session.as_tool()`:

- **`app.agent_session(...)`** gives the model both `python_code` and `reset_session`. Calling reset replaces the interpreter while keeping registered tools, artifacts, and workflows intact.
- **`app.session(...)` + `session.as_tool()`** gives the model only `python_code`, leaving lifecycle and recovery entirely up to your application. Remember to use the borrowed tool's `.instructions` rather than an `AgentSession`'s when building your prompt.

In either mode, a timeout retires the interpreter rather than silently resetting it, because an interrupted script may have already performed external side effects. To prevent oversized return values or stdout from filling model context, configure an [`OutputBudget`](runtime.md#opt-in-output-budgeting-with-artifact-auto-spill) on the session or borrowed tool.

## Grouping, descriptions, and dependencies

### Grouping tools by namespace

Pass a dictionary instead of a list to put functions under a custom namespace:

```python
tools = ToolConfig.local({"ops": [get_runbook]})
```

Inside the interpreter, the agent calls `await tools.ops.get_runbook(service="checkout")`.

### Overriding descriptions and parameter docs

When you want an agent-facing description that differs from a function's docstring, decorate it with `@tool(description=...)`. Use `typing.Annotated` to document individual parameters:

```python
from typing import Annotated
from marionette import tool


@tool(description="Find the team to page during an outage.")
def get_runbook(service: Annotated[str, "Service ID, e.g. checkout"]) -> dict[str, str]:
    """Look up the team that owns a service."""
    owners = {"checkout": "payments", "search": "discovery"}
    return {"owner": owners[service]}
```

You can still pass that decorated function inside a namespace dict like `ToolConfig.local({"ops": [get_runbook]})` as long as you didn't pin a different namespace on `@tool`.

To customize the description of the `python_code` tool itself (what the outer agent framework sees), pass `tool_description` when creating the session:

```python
python = app.agent_session(
    executor=Pyodide(),
    tool_description="Run Python to investigate incidents and look up service owners.",
)
```

### Binding clients and credentials

Register plain Python functions rather than framework-wrapped tool objects (for example, LangChain's `StructuredTool` or Copilot's `Tool`), and bind any application dependencies such as HTTP clients or database pools via closures so they stay out of the guest-visible signature:

```python
import httpx
from marionette import ToolConfig


def runbook_tools(client: httpx.AsyncClient) -> ToolConfig:
    async def get_runbook(service: str) -> dict[str, str]:
        """Look up the team that owns a service."""
        response = await client.get("/runbooks", params={"service": service})
        response.raise_for_status()
        return response.json()

    return ToolConfig.local([get_runbook])
```

The agent only sees `service: str` and calls `await tools.app.get_runbook(service="checkout")`, while `client` and its credentials remain in your application. For access control, rate limits, or human approvals around these calls, add [tool middleware](capabilities.md#apply-policy-approvals-budgets-and-audit-sinks).
