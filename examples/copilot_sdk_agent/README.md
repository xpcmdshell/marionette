# Copilot SDK agent + Marionette

This example gives a GitHub Copilot SDK agent a single tool, `marionette_python`, backed by an explicit Marionette `Session` borrowed through `session.as_tool()`. The session holds Python, CLI, and HTTP incident-analysis tools configured via `ToolConfig.local` with audit middleware, plus persistent artifacts and workflows.

## Run the local smoke path

Run the full incident-analysis flow deterministically without calling Copilot:

```bash
uv run --extra copilot python examples/copilot_sdk_agent/agent.py --smoke
```

State is stored under `.marionette-copilot-example` by default. Add Redis for shared state:

```bash
uv run --extra copilot --extra redis \
  python examples/copilot_sdk_agent/agent.py \
  --smoke \
  --redis-url redis://localhost:6379/0 \
  --redis-prefix marionette \
  --workspace-id copilot-container-demo
```

## Run with GitHub Copilot SDK

This command makes billable model calls and runs generated code in unsandboxed `LocalPython`, so only run it in a trusted environment. For a shorter Copilot example backed by locked `Pyodide`, see [`examples/agents/copilot_agent.py`](../agents/copilot_agent.py).

Install and authenticate the GitHub Copilot CLI, then run:

```bash
uv run --extra copilot python examples/copilot_sdk_agent/agent.py --model gpt-6.2-sol
```

The agent uses `marionette_python` to fetch incidents and runbooks, call the CLI slugifier, save artifacts, create and invoke a workflow, and return a structured summary.

## Run against a hosted `SatelliteServer`

Start the authenticated server in one terminal:

```bash
export MARIONETTE_AUTH_TOKEN="$(python -c 'import secrets; print(secrets.token_urlsafe(32))')"
uv run --extra copilot python examples/copilot_sdk_agent/agent.py \
  --serve-satellite \
  --host 127.0.0.1 \
  --port 8765 \
  --auth-token "$MARIONETTE_AUTH_TOKEN"
```

Connect from another terminal with `--remote-url`:

```bash
uv run --extra copilot python examples/copilot_sdk_agent/agent.py \
  --remote-url http://127.0.0.1:8765 \
  --auth-token "$MARIONETTE_AUTH_TOKEN" \
  --smoke
```

For Redis-backed container hosting, pass `--redis-url`, `--redis-prefix`, and `--workspace-id` to `--serve-satellite`, or see [`examples/hosted_deployment/`](../hosted_deployment/).
