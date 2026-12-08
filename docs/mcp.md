# Connect a coding agent through MCP

[Documentation](README.md)

Marionette exposes its Python interpreter, artifacts, workflows, and host tools through MCP. Agents can discover the getting-started guide through the `marionette://docs/getting-started` resource.

## Connect over stdio

Run directly with `uvx` (no local clone required):

```bash
uvx --from git+https://github.com/xpcmdshell/marionette.git \
  marionette-mcp --executor local --base /absolute/path/to/workspace
```

Or invoke `marionette-mcp` directly when Marionette is installed in your environment:

```bash
marionette-mcp --executor local --base /absolute/path/to/workspace
```

Or load workspace, executor, tools, policy rules, audit sinks, and output budget from a `marionette.toml` manifest:

```bash
marionette-mcp --config /absolute/path/to/marionette.toml
```

The workspace holds tool definitions, workflows, artifacts, and `requirements.txt`. Use an absolute path so the same workspace is selected regardless of where your agent starts.

Choose the executor explicitly:

| Executor | Environment | Configuration |
|---|---|---|
| `--executor local` | Native Python; not a sandbox | `--venv-path` (stdio only), `--python` |
| `--executor pyodide` | Deno-hosted Pyodide sandbox | `--deno-executable`, `--deno-dir` |
| `--executor microsandbox` | Deno/Pyodide and native tools in a fresh local microVM per session | `--microsandbox-image`, `--microsandbox-cpus`, `--microsandbox-memory-mb`, `--microsandbox-network` |

Install `marionette[microsandbox]` and Deno 2.9.6 on the application host before selecting Microsandbox:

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

### Configure tools

Tool selection uses the same flags for `local`, `pyodide`, and `microsandbox`.
By default, the CLI creates and selects `base/tools`. Repeat `--tools PATH` to include
additional definition directories in order; repeated paths are included only once:

```bash
marionette-mcp \
  --executor local \
  --base /absolute/path/to/workspace \
  --tools /absolute/path/to/shared-tools
```

Use `--tool-factory module:factory` to select a Python factory returning a `ToolRegistry`,
including any tool middleware. The factory may be async. It replaces the automatic
`base/tools` selection and cannot be combined with `--tools`. For `local` and `pyodide`,
install the factory module in the application Python environment. It is imported when
the first session starts, and the providers remain shared until the Runtime closes.

For Microsandbox, install CLI executables and your tools' native Python dependencies in the image.
The `base/tools` and additional `--tools` directories contain Marionette tool definitions, not
installations of those tools. These directories are copied into each VM and loaded there.
Use `--microsandbox-workspace PATH` for optional source code and data.
With `--tool-factory`, install the factory module in the image or include it in the supplied
workspace; it is imported separately inside each VM when its session starts. Repeat
`--microsandbox-env NAME` to copy explicitly named environment variables into the VM. Unset
names are errors; other application environment variables are not inherited.

### Share files and select script permissions

For either Deno-based executor, `--sandbox-fs vfs` is the default: script files are private to
Pyodide. Select `real` to pass ordinary configuration, data, and artifact working-copy paths
between scripts and native tools without changing the absolute path:

```bash
marionette-mcp \
  --executor microsandbox \
  --base /absolute/path/to/workspace \
  --sandbox-fs real \
  --microsandbox-network none
```

With Microsandbox this shares files only inside the VM, not files on the application host.
With local Pyodide, `real` grants broad access to the local execution host's ordinary files.
It requires a POSIX execution host and does not provide full native filesystem parity.
See [filesystem modes](execution.md#share-files-with-native-tools) for practical limits and the SDK
equivalent, and [artifact working copies](capabilities.md#work-with-artifact-files) for durable handoff.

`--sandbox-network` and `--sandbox-commands` independently default to `deny`; both accept `allow`,
and network also accepts `deps-only` for the package-host allowlist. Selecting `real` does not
enable either permission. Native tools are not restricted by these script permissions.
Microsandbox's separate `--microsandbox-network none` disables external networking for the whole VM,
including tools and package downloads. Package installation needs both VM egress and script permission.
With local Pyodide, allowing commands grants access to the local machine.

`marionette-satellite serve` accepts the same `--sandbox-fs {vfs,real}` option. Set it on the
satellite, not on a `--remote-url` MCP bridge. Native `--executor local` does not accept sandbox options.

`--deno-executable` and `--deno-dir` select the host Deno binary and cache for either executor.
Tool discovery and `call_tool` always address the current MCP session. `reset_session` creates a
new interpreter and, for Microsandbox, a new VM and tool host; persisted artifacts and workflows
remain available. See [execution environments](execution.md) for the full boundary and package model.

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

To skip syncing pre-configured packages from `requirements.txt` on session startup (for example, when packages are already installed or when running locked Pyodide without network access), pass `--no-sync-deps`. This option applies only to local runtimes and cannot be combined with `--remote-url`.

## Start a fresh interpreter

The agent can call the `reset_session` MCP tool after a timeout or when it wants to discard interpreter state. Resetting waits for any active run to finish, closes the old session, and opens a new one.

Variables and imports are lost. Persisted artifacts and workflows remain. Resetting never retries earlier code.

Run `marionette-mcp --help` for the full option reference, including additional tool directories and Redis storage configuration.
