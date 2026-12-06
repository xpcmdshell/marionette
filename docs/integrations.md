# Integrations

[Documentation](README.md)

## GitHub Copilot SDK

[`../examples/copilot_sdk_agent/`](../examples/copilot_sdk_agent/) exposes a single `marionette_python` tool to GitHub Copilot SDK by borrowing an open session via `session.as_tool()`.

The example supports:

- Local `Runtime` with `LocalPython` and inline providers plus audit middleware via `ToolConfig.local`.
- Hosted `RuntimeClient` (`--remote-url`).
- File or Redis storage.
- A deterministic `--smoke` mode that runs the full workflow without calling Copilot.

### Run locally (smoke mode)

Run from the repository root:

```bash
uv run --extra copilot python examples/copilot_sdk_agent/agent.py --smoke
```

### Connect to a hosted `SatelliteServer`

Run from the repository root against a server started with `--serve-satellite`:

```bash
uv run --extra copilot python examples/copilot_sdk_agent/agent.py \
  --remote-url http://127.0.0.1:8765 \
  --auth-token "$MARIONETTE_AUTH_TOKEN" \
  --smoke
```
