# Integrations

[Documentation](README.md)

## GitHub Copilot SDK

[`../examples/copilot_sdk_agent/`](../examples/copilot_sdk_agent/) exposes one `marionette_python` tool to GitHub Copilot SDK. The example opens a scoped Session, borrows it with `session.as_tool()`, and returns serialized `RunResult` data to Copilot: a compact payload with `include_events=True` because the adapter reports event-count telemetry. Its deterministic smoke path consumes the same session's scoped stream.

The integration supports:

- local `Runtime` with `LocalPython`, where the executor is always explicit;
- an authenticated `RemotePython` worker (`--worker-url`), while local host policy remains authoritative;
- an authenticated hosted `RuntimeClient` (`--remote-url`);
- file or Redis-backed state; and
- the deterministic `--smoke` path without calling Copilot.

Startup validates configuration before allocating the runbook server, storage, or Runtime, and tears down partial startup on failure. The Copilot turn ends on the SDK's terminal events (`SessionErrorData`, `SessionShutdownData`, aborted idle) with a meaningful error instead of waiting for idle forever.

### Run the local smoke path

Run this command from the repository root:

```bash
uv run --extra copilot python examples/copilot_sdk_agent/agent.py --smoke
```

### Use a hosted RuntimeClient

The hosted-client path expects a server configured with the same incident tools. Run this command from the repository root:

```bash
uv run --extra copilot python examples/copilot_sdk_agent/agent.py \
  --remote-url http://127.0.0.1:8765 \
  --auth-token "$MARIONETTE_AUTH_TOKEN" \
  --smoke
```

No Copilot, Redis, container, or vendor-specific executor is implied by the core runtime; install only the extras used by the example.
