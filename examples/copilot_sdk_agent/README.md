# Copilot SDK agent + Marionette

This example is a full end-to-end DX exercise: a GitHub Copilot SDK agent receives one
custom tool, `marionette_python`, and must solve a small incident-analysis problem by
writing code inside Marionette.

The Marionette runtime behind the tool includes:

- a persistent local Python subprocess, or an authenticated remote satellite;
- FileStorage-backed artifacts, workflows, deps, and vector cache;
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
```

## Run with GitHub Copilot SDK

Prerequisites:

1. Install and authenticate GitHub Copilot CLI.
2. Install this project with the Copilot extra.

```bash
uv run --extra copilot python examples/copilot_sdk_agent/agent.py --satellite
```

The agent is asked to solve the incident-analysis task using only the
`marionette_python` tool. The task intentionally requires tool calls, artifact writes,
workflow creation/invocation, dependency inspection, and result reporting.
