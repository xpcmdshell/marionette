# Capabilities and storage

[Documentation](README.md)

## Runtime namespaces

Agent code receives generated namespaces backed by the host's typed service facades:

| Namespace | Purpose |
| --- | --- |
| `tools.*` | Configured CLI, HTTP, MCP, and Python tool bindings. |
| `artifacts.*` | Save values or files, load, list, search, export, import, and delete durable state. |
| `workflows.*` | Search, create, update, invoke, export, import, and delete workflows. |
| `deps.*` | Inspect configured dependencies and request environment-specific synchronization. |

These guest-side facades do not expose raw stores or provider objects to the interpreter. Host applications can use `session.tools` for the selected session's tools and `runtime.artifacts`, `runtime.workflows`, and `runtime.deps` for shared state. `runtime.tools` addresses application-host tools; Microsandbox tools instead belong to individual sessions.

Example guest code:

```python
services = await artifacts.load("service-watchlist.json")
for service in services:
    status = await tools.github.get_service_status(service=service)
    await artifacts.save(f"handoffs/{service}.json", status)
```

## Configure tools

Tools are application capabilities, not ambient imports. The [Python tool example](getting-started.md#add-a-python-tool-and-dependencies) wires a `PythonToolProvider`; the same `tools=[...]` list accepts `CLIToolProvider`, `HTTPToolProvider`, and MCP providers.

`Runtime.from_base()` also loads declarative CLI, HTTP, and MCP definitions from `base/tools`. From the repository root, validate and inspect those definitions with:

```bash
marionette-tools validate .marionette/tools
marionette-tools inspect .marionette/tools
```

For Microsandbox, configure tool bindings on `MicrosandboxPython`, not `Runtime`. Install CLI
executables and your tools' native Python dependencies in the VM image. Marionette uploads the
tool-definition directories and optional workspace files you explicitly supply, not your host's
installed tools. Providers and their policy run inside the VM. See
[VM tool configuration](execution.md#configure-tools-on-the-vm) for tool definitions,
Python factories, native dependencies, and explicit credentials.

### Connect MCP providers from Python

`MCPToolProvider` provides stdio and streamable HTTP factories. Each owns its MCP connection, connects on first use, and closes when the runtime closes.

```python
from marionette import MCPToolProvider, Runtime

runtime = Runtime(
    tools=[
        MCPToolProvider.stdio(
            "exa",
            "npx",
            ["-y", "exa-mcp-server"],
            env={"EXA_API_KEY": api_key},
        ),
        MCPToolProvider.streamable_http(
            "weather",
            "https://mcp.example.com/mcp",
            headers={"Authorization": f"Bearer {token}"},
        ),
    ]
)
```

Both factories accept request and stream-idle deadlines. A tool requires parameters only when the MCP schema's `required` list says so. To manage the connection yourself, construct `MCPToolProvider(namespace=..., session=...)` around an already-connected MCP session.

See [MCP server and provider configuration](mcp.md) for the full flag and configuration reference.

## Manage dependencies

Opening a session provisions configured dependencies automatically. With the default `sync_deps=True`, Marionette runs `deps.sync()` in the interpreter, bounded by the executor's startup deadline. Pass `sync_deps=False` when packages are already installed or the executor has no package egress.

Host-side dependency changes update configuration; they do not install packages into an already-open interpreter without a sync. Guest `deps.add()` updates configuration and installs the package when runtime changes are permitted. It raises when the runtime was given an immutable `deps=[...]` list.

To let guest code request package changes at runtime, supply an explicit dependency manager:

```python
from marionette import DependencyManager, MemoryDependencyStore, Runtime

runtime = Runtime(
    deps=DependencyManager(
        store=MemoryDependencyStore(["packaging"]),
        allow_runtime=True,  # guest deps.add()/remove() then install or edit the list
    )
)
```

The MCP CLI exposes this opt-in as `--dangerously-allow-runtime-deps`. See [MCP server configuration](mcp.md) before enabling it.

## Persist and search artifacts

Guest code saves values with `artifacts.save(name, data)` and files with `artifacts.save_file(path, name=..., description=..., metadata=...)`. The interpreter reads the file where it runs, and only its bytes cross to the host. Host code calls the same operations on the facade:

```python
record = await runtime.artifacts.save_file("reports/summary.pdf")  # name defaults to the basename
```

Artifacts are created through `save` and `save_file`, whether the caller is guest code, a host facade, or an MCP tool.

Search artifact names with case-sensitive Python glob patterns. `/` is the path separator, `*` matches within one segment, and `**` includes nested paths. Recursive matching includes hidden names. Search results are metadata records sorted by name, not file contents.

```python
pdf_records = await artifacts.search(pattern="reports/**/*.pdf")
```

This pattern finds PDFs directly under `reports/` and in nested paths. Saved artifacts belong to the configured workspace; session variables are not saved automatically.

### Work with artifact files

Guest `artifacts.save()` and `artifacts.load()` also stage a working copy beneath `artifacts.path`.
Use that path rather than hard-coding a temporary directory. With `Sandbox(fs="real")`, the staging
directory is native to the execution host and shared with its native tools at the same absolute path.
For Microsandbox that host is the VM, not the application machine. With `fs="vfs"` (the default),
staged files remain in Pyodide's private `/marionette/artifacts` directory and native tools cannot
open them.

For example, after saving or loading an input, guest code can prepare a path for a configured native
tool:

```python
from pathlib import Path

await artifacts.save("job.json", {"format": "pdf", "title": "Summary"})
job_path = Path(artifacts.path) / "job.json"
# Pass str(job_path) to the native tool's configuration-file parameter.
```

Tools can also write results into this directory. Persist a result explicitly:

```python
await artifacts.save_file(Path(artifacts.path) / "summary.pdf", name="reports/summary.pdf")
```

Editing a staged file does not update its stored artifact. Call `save_file()` after the edit to
persist the new bytes, or `save()` with a new value. A later `load()` stages the stored version again.
On Pyodide-based executors, working copies are session-local, not the durable store. A replacement
session must load saved artifacts again. Ordinary file edits outside staging are not automatically
saved as artifacts either. See [filesystem modes](execution.md#share-files-with-native-tools) for sharing
and permission boundaries.

## Use shared storage

For a shared deployment, supply caller-owned Redis storage explicitly. The runtime owns stores it creates, but it does not close storage supplied by the caller.

```python
from marionette import RedisStorage, Runtime

storage = RedisStorage(
    url="redis://localhost:6379/0",
    prefix="marionette",
    workspace_id="team-a",
    allow_runtime_deps=False,
)
runtime = Runtime(storage=storage)
```

Artifacts, workflows, dependency state, and vector indexes then use the configured storage backend. State promotion remains available through `marionette-store`.

See [deployment](deployment.md) for hosted and shared-runtime guidance.

## Apply policy and audit middleware

Use `middleware` for the boundary covering code execution and every host operation. Use `tool_middleware` for provider-specific tool middleware. A denial is returned as structured `ErrorInfo(kind="policy_denied", ...)` rather than hidden behind a transport-specific exception.

Run [`examples/production_policy.py`](../examples/production_policy.py) from the repository root for an example of tool policy, explicit session lifetime, and audit evidence.
