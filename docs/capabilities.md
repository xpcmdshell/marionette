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

These guest-side facades do not expose raw stores or provider objects to the interpreter. Host applications use `session.tools` for tool discovery and calls, and `runtime.artifacts`, `runtime.workflows`, and `runtime.deps` for shared state.

Example guest code:

```python
services = await artifacts.load("service-watchlist.json")
for service in services:
    status = await tools.github.get_service_status(service=service)
    await artifacts.save(f"handoffs/{service}.json", status)
```

### Give an agent only your tools

Set `artifacts`, `workflows`, and `deps` to `False` on the runtime to give the agent a
persistent Python interpreter with just the `tools` namespace:

```python
runtime = Runtime(
    tools=ToolConfig.local([search_customers, get_orders]),
    artifacts=False,
    workflows=False,
    deps=False,
)
```

You can disable each namespace independently. For example, leave out `artifacts=False`
if the agent should be able to save reports. Omitting an option or passing `None` uses
the configured storage backend, or in-memory storage by default.

The settings apply to every session on the runtime, including code inside workflows.
Marionette leaves disabled namespaces out of the interpreter, agent instructions, and MCP
tool list. The runtime also rejects direct calls to those services. If you disable
artifacts, omit `output_budget` because it saves oversized results as artifacts.

These settings control Marionette's APIs. They don't restrict Python's own file access,
imports, or what your tools can do. Choose an [executor and sandbox](execution.md)
that fit your application's permissions.

## Configure tools

Pass a `ToolConfig` to `Runtime(tools=...)`. For local executors, you can pass ordinary Python functions directly to `ToolConfig.local` without a decorator: a list puts them under `tools.app`, and a dict groups them under custom namespaces:

```python
tools = ToolConfig.local([current_status])           # await tools.app.current_status(...)
tools = ToolConfig.local({"ops": [current_status]})  # await tools.ops.current_status(...)
```

Each function's docstring becomes its tool description. Use `@tool` when you want to attach tags, set a namespace on the function itself, or [override the description](integrations.md#overriding-descriptions-and-parameter-docs):

```python
from marionette import LocalPython, Runtime, ToolConfig, tool


@tool("ops", tags=("read",))
async def current_status(service: str) -> dict:
    """Return service health."""
    return {"service": service, "state": "healthy"}


runtime = Runtime(tools=ToolConfig.local([current_status]))
async with runtime:
    async with runtime.session(executor=LocalPython()) as session:
        status = await session.tools.call("ops.current_status", {"service": "checkout"})
```

Decorated functions remain ordinary Python callables and are grouped automatically by
namespace (if you pass a `@tool` function inside a namespace dict, don't set a conflicting
namespace on the decorator). Pass plain Python functions rather than framework-wrapped tool
objects, and [bind clients or credentials in your application](integrations.md#binding-clients-and-credentials).

For namespace-level descriptions or shared tags across many functions,
use `PythonToolProvider("ops", description="...", tags=(...))` with `@provider.tool` or a
sequence/mapping of functions.

Python function type annotations and defaults are preserved in `signature` metadata when
agents inspect `await tools.list()` or `await tools.search(...)`. Descriptions attached via
`typing.Annotated[str, "Customer ID"]` (or Pydantic `Field(description=...)`) and Pydantic
`BaseModel` parameter schemas are also surfaced in `parameter_docs`.

To onboard an existing HTTP API from an OpenAPI 3.x spec (dict, local JSON/YAML file, or URL),
use `HTTPToolProvider.from_openapi(...)` with explicit route filtering (`include=[...]` or
`read_only=True`):

```python
from marionette import HTTPToolProvider

billing = HTTPToolProvider.from_openapi(
    "billing",
    "https://api.internal/openapi.json",
    include=["GET /invoices/*", "POST /invoices"],
    auth=resolve_billing_headers,
)
```

`ToolConfig.local` accepts `@tool` functions alongside Python, CLI, HTTP, and MCP providers and optional
`middleware=[...]`. It keeps these Python objects in the application process and works with
`LocalPython` and local `Pyodide`. See the [Python tool example](getting-started.md#add-a-python-tool-and-dependencies)
for calling the same tool from an agent script.

### Connect MCP providers from Python

`MCPToolProvider` provides stdio and streamable HTTP factories. Each owns its MCP connection
and connects on first use. With `ToolConfig.local`, these connections are shared by the
Runtime's local sessions and close when the Runtime closes.

```python
from marionette import MCPToolProvider, Runtime, ToolConfig

runtime = Runtime(
    tools=ToolConfig.local(
        [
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
)
```

Both factories accept request and stream-idle deadlines. A tool requires parameters only when the MCP schema's `required` list says so. To manage the connection yourself, construct `MCPToolProvider(namespace=..., session=...)` around an already-connected MCP session.

See [MCP server and provider configuration](mcp.md) for the full flag and configuration reference.

### Load portable tool definitions or a factory

Use a directory of declarative CLI, HTTP, or MCP definitions when tool configuration lives
outside your application code:

```python
from marionette import Runtime, ToolConfig

runtime = Runtime(tools=ToolConfig.directory("./tool-definitions", "./shared-tools"))
```

The directories must exist. Their paths are normalized and validated when the configuration
is constructed, and definitions are loaded in argument order when tools start.
`Runtime.from_base(".marionette")` creates `.marionette/tools` and selects that directory
automatically, alongside file-backed storage. An explicit `tools=` replaces that selection:

```python
# Keep the automatic workspace layout, but select only these tool definitions.
runtime = Runtime.from_base(
    ".marionette",
    tools=ToolConfig.directory("./tool-definitions"),
)
```

To include both directories, select both explicitly with
`ToolConfig.directory(".marionette/tools", "./tool-definitions")` after creating them.
An explicit `ToolConfig.local(...)` likewise replaces the automatic directory.

For Python providers and tool middleware that should be created where a session runs,
select an importable factory:

```python
runtime = Runtime(tools=ToolConfig.factory("backend_tools:make_tools"))
```

The factory takes no arguments and returns a `ToolRegistry`, either directly or through an
awaitable. It owns the providers and tool middleware. See the
[factory example](execution.md#configure-tools-on-the-vm) for a complete module.

Directory and factory configurations work with local executors, Microsandbox, Modal, and
Sprite. Opening a Runtime does not load definitions or import factories. The first local
session initializes the Runtime's shared registry, which lives until `Runtime.close()`.
Each VM/container session instead loads its own definitions or imports its factory inside
that backend, and closes its providers with the session.

For VM/container sessions, install CLI executables and native Python dependencies in the
image, or through Sprite's setup commands. A factory module must be installed there or
included in the executor's `workspace`. Marionette copies explicitly selected directories
and workspace files, not the application's installed tools. Copying a workspace does not
automatically select a `workspace/tools` directory. See
[Microsandbox](execution.md#configure-tools-on-the-vm), [Modal](modal.md#script-permissions-and-native-tools),
and [Sprite](execution.md#configure-sprite-tools-and-script-permissions) for packaging and credentials.

Validate and inspect declarative definitions with:

```bash
marionette-tools validate .marionette/tools
marionette-tools inspect .marionette/tools
```

See [declarative tool definitions](tool-definitions.md) for the complete YAML/JSON schema for CLI, HTTP, and MCP tools.

## Manage dependencies

Opening a session provisions configured dependencies automatically. With the default `sync_deps=True`, Marionette runs `deps.sync()` in the interpreter, bounded by the executor's startup deadline. Pass `sync_deps=False` when packages are already installed or the executor has no package egress.

Host-side dependency changes update configuration; they do not install packages into an already-open interpreter without a sync. Guest `deps.add()` updates configuration and installs the package when runtime changes are permitted. It raises when the runtime was given an immutable `deps=[...]` list.

To let guest code request package changes at runtime, supply an explicit dependency manager:

```python
from marionette import Runtime
from marionette.dependencies import DependencyManager, MemoryDependencyStore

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
Working copies belong to the session, even when multiple `LocalPython` sessions use the same
`workdir`. A replacement session must load saved artifacts again. Ordinary file edits outside
staging are not automatically saved as artifacts either. See [filesystem modes](execution.md#share-files-with-native-tools) for sharing
and permission boundaries.

The `artifacts.save.*` events include the artifact name but omit `arguments.data`. To inspect
the value before storage, use boundary middleware on the Runtime.

## Publish workflow versions

`await workflows.create(name, source, description=..., tags=...)` publishes a complete definition.
The first version is 1. Repeating the current source, effective description, and tags returns the
same version. Changing any of them creates the next version, even when restoring an older definition.
Use `await workflows.history(name)` to list versions and `await workflows.export(name, version=1)`
to read a specific version.

To change only some fields, use `await workflows.update(name, description="...", expected_version=n)`.
The update fails if another writer has changed the workflow since you read version `n`.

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

Artifacts, workflows, dependency state, and vector indexes then use the configured storage backend.

### Promote and inspect workspaces with `marionette-store`

Use `marionette-store` to copy, diff, inspect, or pull workflows, artifacts, dependencies, and tool definitions between local file workspaces and Redis:

```bash
# Promote a local workspace into Redis
marionette-store bootstrap \
  --source .marionette \
  --target redis://localhost:6379/0 \
  --redis-prefix marionette \
  --workspace-id team-a \
  --type all

# Inspect or compare state
marionette-store list --target redis://localhost:6379/0 --redis-prefix marionette --workspace-id team-a
marionette-store diff --source .marionette --target redis://localhost:6379/0 --redis-prefix marionette --workspace-id team-a
```

See [deployment](deployment.md) for hosted and shared-runtime guidance.

## Semantic workflow search

By default, `WorkflowLibrary` uses keyword search (`KeywordWorkflowSearch`). For semantic retrieval over workflow descriptions and metadata, install `marionette[semantic]` and pass `EmbeddingWorkflowSearch`:

```python
from marionette import Runtime
from marionette.workflows import (
    EmbeddingWorkflowSearch,
    MemoryVectorStore,
    MemoryWorkflowStore,
    SentenceTransformerEmbedder,
    WorkflowLibrary,
)

library = WorkflowLibrary(
    store=MemoryWorkflowStore(),
    search=EmbeddingWorkflowSearch(
        embedder=SentenceTransformerEmbedder("bge-small"),
        vector_store=MemoryVectorStore(),
    ),
)
runtime = Runtime(workflows=library)
```

`FileStorage` and `RedisStorage` also provide durable vector stores via `storage.vector_store()`.

## Promote approved workflows and invoke deterministically

To keep human-reviewed workflows read-only while letting agents iterate on drafts, combine two
`WorkflowStore` instances with `LayeredWorkflowStore(base=approved_store, overlay=draft_store)`:

```python
from marionette import LayeredWorkflowStore, Runtime
from marionette.workflows import FileWorkflowStore, WorkflowLibrary

store = LayeredWorkflowStore(
    base=FileWorkflowStore("./approved-workflows"),  # read-only, Git-managed
    overlay=FileWorkflowStore("./draft-workflows"),  # writable by agents
)
runtime = Runtime(workflows=WorkflowLibrary(store=store))
```

Base workflows are tagged `provenance["tier"] == "approved"` and reject agent updates or deletes
with `PermissionError`. To execute any workflow deterministically from application code, CI, or
cron without an LLM in the loop, call `await session.invoke_workflow("name", **kwargs)` (supported
on both `Session` and `RemoteSession`).

## Apply policy, approvals, budgets, and audit sinks

`policy_middleware` enforces sync or async policy decisions on both Runtime boundary calls (`code`,
`artifacts`, `workflows`, `deps`, and local `tools` via `Runtime(middleware=[...])`) and
provider-level tool calls (`ToolConfig.local(providers, middleware=[...])`). Passing
`audit_log=AuditLog()` is optional; supply `JsonlAuditSink(path)`, `LoggingAuditSink()`, or
`OpenTelemetryAuditSink()` to stream structured audit records durably (with `retain_entries=False`
for constant memory in long-lived servers). Pair `opentelemetry_middleware()` (requires
`marionette[otel]`) with your application's OpenTelemetry `Tracer` to emit nested spans for
`code.run`, tool calls, and storage operations with session/execution/principal attributes.

Attach non-secret caller metadata (`user_id`, `tenant_id`, `roles`) per session with
`runtime.session(executor=..., context={...})` or `SatelliteServer(..., authenticate=...)`.
Marionette propagates that metadata and each run's `execution_id` onto `BoundaryContext`,
`ToolContext`, and every `AuditLog` entry. Keep credentials out of `context`; resolve per-user
headers dynamically on `HTTPToolProvider(..., auth=resolve_headers)` instead.

For human-in-the-loop approvals, return `PolicyDecision.require_approval(...)` from your policy:

- **Interactive approval (in-session):** pass `on_approval=async_approver` to `policy_middleware`.
  Marionette pauses the active session's compute deadline while awaiting the human decision, so
  a 30–60 second compute timeout does not kill an approval in progress.
- **Durable async approval (minutes to days):** pass `approval_store=runtime.approvals` (backed
  by `FileStorage` or `RedisStorage`) and optional `match_context_keys=("tenant_id",)`. The run
  returns `RunResult(status="approval_required", pending_approval=...)` without killing the
  interpreter so you can close the session/VM immediately. Later, call
  `runtime.approvals.approve(approval_id, approver=...)`; the resulting single-use grant is
  pinned to the exact canonical action and arguments hash.

Use `call_budget_middleware(max_calls_per_run=..., per_namespace={...})` to cap tool fan-out
within a single execution. For a portable Python factory, put tool middleware on its returned
`ToolRegistry` so it runs with the providers and covers both script calls and direct
`session.tools` calls:

```python
from marionette import (
    AuditLog,
    JsonlAuditSink,
    PolicyDecision,
    PythonToolProvider,
    Runtime,
    ToolConfig,
    call_budget_middleware,
    policy_middleware,
)

audit = AuditLog(sink=JsonlAuditSink(".marionette/audit.jsonl"))

async def evaluate(request, context):
    if request.name == "ops.secret":
        return PolicyDecision.deny(rule_id="no-secrets", reason="Restricted tool")
    return PolicyDecision.allow(rule_id="allow-ops", reason="Approved tool")

runtime = Runtime(
    tools=ToolConfig.local(
        PythonToolProvider("ops", [status, secret]),
        middleware=[
            policy_middleware(evaluate, audit_log=audit),
            call_budget_middleware(max_calls_per_run=50, audit_log=audit),
        ],
    )
)
```

Runtime middleware also covers application-local tool operations, but it does not intercept
tools inside a VM/container. A denial is returned as structured
`ErrorInfo(kind="policy_denied", ...)` rather than hidden behind a transport-specific exception.

Run [`examples/production_policy.py`](../examples/production_policy.py) from the repository root for a complete runnable policy and audit example.
