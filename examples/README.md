# Marionette examples

Run these commands from a repository checkout with Python 3.13+ and [uv](https://docs.astral.sh/uv/).

## Local examples (no model required)

- [Quickstart](quickstart.py): declarative CLI tool, workflow, artifact, and local Python session:
  ```sh
  uv run python examples/quickstart.py --workspace .marionette
  ```
- [Policy and audit](production_policy.py): tool middleware allowing one call, denying another, and recording audit evidence:
  ```sh
  uv run python examples/production_policy.py --workspace .marionette
  ```
- [Hosted deployment](hosted_deployment/README.md): authenticated `SatelliteServer` with Redis and Docker Compose.

## Agent framework examples (live models)

Each script under `examples/agents/` is self-contained: it exposes two sample functions (`fetch_incidents` and `get_runbook`) to a locked `Pyodide` interpreter and connects it to an agent framework (or a plain OpenAI tool loop). These scripts require [Deno](https://deno.com/) and make billable model calls.

For OpenAI or any OpenAI-compatible endpoint (such as OpenRouter), set `OPENAI_API_KEY`, `OPENAI_MODEL`, and optionally `OPENAI_BASE_URL`:

```sh
export OPENAI_API_KEY=...
export OPENAI_MODEL=gpt-6.2-sol
```

| Example | Command |
| --- | --- |
| [Deep Agents](agents/deep_agents.py) | `uv run --group examples --extra langchain python examples/agents/deep_agents.py` |
| [Pydantic AI](agents/pydantic_agent.py) | `uv run --group examples --extra pydantic-ai python examples/agents/pydantic_agent.py` |
| [OpenAI Agents SDK](agents/openai_agent.py) | `uv run --extra openai-agents python examples/agents/openai_agent.py` |
| [Plain ReAct loop](agents/react.py) | `uv run --group examples python examples/agents/react.py` |

For **GitHub Copilot SDK**, sign in with `copilot login` and set `COPILOT_MODEL`:

```sh
COPILOT_MODEL=gpt-6.2-sol uv run --extra copilot python examples/agents/copilot_agent.py
```

For a full multi-provider Copilot example with CLI tools, HTTP tools, audit middleware, and optional hosted Redis deployment, see [`examples/copilot_sdk_agent/`](copilot_sdk_agent/README.md).
