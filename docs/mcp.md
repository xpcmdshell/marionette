# Connect a coding agent through MCP

[Documentation](README.md)

Marionette exposes its Python interpreter, artifacts, workflows, and host tools through MCP. Agents can discover the getting-started guide through the `marionette://docs/getting-started` resource.

## Connect over stdio

Configure your coding agent to launch:

```bash
marionette-mcp --executor local --base /absolute/path/to/workspace
```

The workspace holds tool definitions, workflows, artifacts, and `requirements.txt`. Use an absolute path so the same workspace is selected regardless of where your agent starts.

Choose the executor explicitly:

| Executor | Environment | Configuration |
|---|---|---|
| `--executor local` | Native Python; not a sandbox | `--venv-path` (stdio only), `--python` |
| `--executor pyodide` | Deno-hosted Pyodide sandbox | `--deno-executable`, `--deno-dir` |
| `--executor microsandbox` | Local session-owned native Python microVM | `--microsandbox-image`, `--microsandbox-cpus`, `--microsandbox-memory-mb`, `--microsandbox-network` |

Install `marionette[microsandbox]` before selecting Microsandbox:

```bash
pip install 'marionette[microsandbox]'
marionette-mcp \
  --executor microsandbox \
  --base /absolute/path/to/workspace \
  --microsandbox-image python:3.13-slim \
  --microsandbox-cpus 2 \
  --microsandbox-memory-mb 2048 \
  --microsandbox-network none
```

CPU and memory values must be positive; memory is measured in MiB. Network is `public` or `none`.
Microsandbox runs on the local backend only. A cloud-selected SDK backend is rejected before a VM
is provisioned, and no cloud account is needed. Executor-specific options are rejected with another
executor, and all local executor options are rejected when `--remote-url` selects a hosted Runtime.

## Connect over HTTP

For agents that connect to an HTTP endpoint, start a Streamable HTTP server:

```bash
marionette-mcp \
  --executor local \
  --base /absolute/path/to/workspace \
  --transport http \
  --host 127.0.0.1 \
  --port 8765 \
  --http-auth-token "$MARIONETTE_MCP_AUTH_TOKEN"
```

Configure the agent to connect to `http://127.0.0.1:8765/mcp` with that bearer token. Authentication is required unless you explicitly pass `--insecure-local-dev`.

The local executor gives each HTTP client a separate temporary Python environment by default.
Use `--python` to select a caller-owned Python installation for all clients. `--venv-path` is
available only with stdio.

## Use an existing hosted runtime

To keep execution and storage on a hosted runtime, launch a stdio bridge:

```bash
marionette-mcp \
  --remote-url https://runtime.example.com \
  --auth-token "$MARIONETTE_AUTH_TOKEN"
```

The hosted runtime owns the workspace, executor, and dependency permissions. Configure those on the host, not on the bridge. The bridge can also serve HTTP using the transport options above; its inbound MCP token is separate from the token used to connect to the hosted runtime.

## Configure execution deadlines

Use `--execution-timeout SECONDS` to set the deadline for each `run_code` call. The default is 60 seconds, in both local and remote modes. Agents cannot extend it through their tool arguments.

`--startup-timeout SECONDS` separately controls local executor startup. It defaults to 30 seconds for native Python and 120 seconds for Pyodide and Microsandbox. Both timeout options require finite, positive values.

## Allow agents to install packages

Runtime dependency changes are disabled by default. To let an agent use `deps.add()` and `deps.remove()`, opt in when starting a local runtime:

```bash
marionette-mcp \
  --executor local \
  --base /absolute/path/to/workspace \
  --dangerously-allow-runtime-deps
```

Installing packages can execute third-party code. This permission does not remove sandbox restrictions or bypass other host policies. It applies to both file and Redis storage, and cannot be set on a `--remote-url` bridge.

## Start a fresh interpreter

The agent can call the `reset_session` MCP tool after a timeout or when it wants to discard interpreter state. Resetting waits for any active run to finish, closes the old session, and opens a new one.

Variables and imports are lost. Persisted artifacts and workflows remain. Resetting never retries earlier code.

Run `marionette-mcp --help` for the full option reference, including additional tool directories and Redis storage configuration.
