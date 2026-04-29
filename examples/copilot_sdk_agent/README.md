# Copilot SDK agent + Marionette

This example is a full end-to-end DX exercise: a GitHub Copilot SDK agent receives one
custom tool, `marionette_python`, and must solve a small incident-analysis problem by
writing code inside Marionette.

The Marionette runtime behind the tool includes:

- a persistent local Python subprocess, or an authenticated remote satellite;
- FileStorage- or Redis-backed artifacts, workflows, deps, and vector cache;
- host-mediated Python, CLI, and HTTP tool providers;
- audit middleware for host tool calls;
- configured dependency state;
- artifact persistence;
- generated workflow bindings;
- streaming/result events surfaced back through the Copilot tool result;
- explicit lifecycle cleanup.

## Run the deterministic smoke path

The smoke path does not call Copilot. It executes the same Marionette tool that the
Copilot SDK agent receives, so you can validate the runtime wiring quickly.

```bash
uv run --extra testing python examples/copilot_sdk_agent/agent.py --smoke --satellite
uv run --extra testing python examples/copilot_sdk_agent/agent.py --smoke --satellite --redis-url redis://localhost:6379/0 --workspace-id copilot-container-demo
```

## Run with GitHub Copilot SDK

Prerequisites:

1. Install and authenticate GitHub Copilot CLI.
2. Install this project with the Copilot extra.

```bash
uv run --extra copilot python examples/copilot_sdk_agent/agent.py --satellite
uv run --extra copilot --extra redis python examples/copilot_sdk_agent/agent.py --satellite --redis-url redis://localhost:6379/0 --workspace-id copilot-container-demo
```

The agent is asked to solve the incident-analysis task using only the
`marionette_python` tool. The task intentionally requires tool calls, artifact writes,
workflow creation/invocation, dependency inspection, and result reporting.

## Container satellite + Redis persistence

This is the production-shaped setup: Copilot talks to an app process that exposes the
`marionette_python` tool, Marionette executes through an already-running authenticated
satellite container, and Redis stores workflows, artifacts, dependencies, and vectors
across satellite restarts. The satellite container runs this example in
`--serve-satellite` mode so the incident, CLI, and HTTP providers are registered in the
remote runtime.

```bash
docker run --rm --name marionette-redis -p 6379:6379 redis:7

export MARIONETTE_AUTH_TOKEN="$(python - <<'PY'
import secrets
print(secrets.token_urlsafe(32))
PY
)"
export MARIONETTE_REDIS_URL="redis://host.docker.internal:6379/0"

docker run --rm -p 8765:8080 \
  -e MARIONETTE_AUTH_TOKEN \
  -e MARIONETTE_REDIS_URL \
  -e MARIONETTE_REDIS_PREFIX=marionette \
  -e MARIONETTE_WORKSPACE_ID=copilot-container-demo \
  your-marionette-copilot-example-image:latest \
  python examples/copilot_sdk_agent/agent.py --serve-satellite --host 0.0.0.0 --port 8080

uv run --extra copilot python examples/copilot_sdk_agent/agent.py \
  --satellite-url http://127.0.0.1:8765 \
  --auth-token "$MARIONETTE_AUTH_TOKEN"
```

For a deterministic no-Copilot check of the same Marionette wiring, use `--smoke`.
