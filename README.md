# Marionette

Marionette is a portable code-mode runtime for agents. An agent writes ordinary async
Python inside an explicit `Session`; the application owns the runtime, capabilities,
state, policy, and execution location.

The useful boundary is simple:

- **Runtime** owns configured tools, artifacts, workflows, dependencies, middleware,
  and provider lifetimes.
- **Session** owns one interpreter and one active execution at a time.
- **Executor** decides where that interpreter runs (`LocalPython`, `Pyodide`,
  `ModalPython`, or a remote worker through `RemotePython`).
- **RuntimeClient** connects to an already hosted Runtime and is different from a
  remote worker transport.

There are no implicit runtimes, hidden execution queues, or compatibility aliases.

## What agents can do

Inside a session, agent code can:

- call configured CLI, HTTP, MCP, or Python tools through generated `tools.*` bindings;
- save and load durable state through `artifacts.*`;
- create, search, and invoke reusable `workflows.*`;
- inspect or request dependency changes through `deps.*`;
- use normal Python control flow, async I/O, and approved packages.

The host mediates every capability. Applications can add boundary middleware for
policy, approvals, auditing, redaction, request rewriting, and observability before
an operation reaches a provider or store.

## Quick start

The executable quickstart creates a declarative tool and then uses the public
Runtime+Session API:

```bash
uv run python examples/quickstart.py --workspace .marionette
```

The recipes below build one application up in three steps. Every session names
its executor explicitly; there is no default execution location.

### 1. Two executions in one session

```python
import asyncio

from marionette import LocalPython, Runtime


async def main() -> None:
    runtime = Runtime()  # in-memory tools, artifacts, workflows, and dependencies
    async with runtime:
        async with runtime.session(executor=LocalPython()) as session:
            result = await session.run("value = 2 + 2")
            result.raise_for_status()
            result = await session.run("value * 3")  # globals persist between executions
            result.raise_for_status()
            print(result.value)  # 24


asyncio.run(main())
```

A run's `value` is the value of its final expression; printed output arrives
separately as `stdout`. `raise_for_status()` returns `None` on success and raises
the public `marionette.RunError` otherwise; the exception carries the full
`result` for inspection.

### 2. A Python tool provider, dependencies, and an explicit executor

```python
import asyncio

from marionette import LocalPython, PythonToolProvider, Runtime


async def current_status(service: str) -> dict:
    return {"service": service, "state": "healthy"}


async def main() -> None:
    runtime = Runtime(
        tools=[
            PythonToolProvider(
                namespace="ops",
                functions={"current_status": current_status},
            )
        ],
        deps=["packaging"],  # installed into the interpreter when the session starts
    )
    async with runtime:
        async with runtime.session(executor=LocalPython()) as session:
            result = await session.run(
                """
import packaging.version
status = await tools.ops.current_status(service="checkout")
{"service": status["service"], "state": status["state"], "major": packaging.version.Version("24.0").major}
"""
            )
            result.raise_for_status()
            print(result.value)


asyncio.run(main())
```

Opening a session provisions configured dependencies by running `deps.sync()`
inside the interpreter, bounded by the executor's startup deadline. Pass
`sync_deps=False` to `runtime.session()` when you manage packages yourself or
the executor has no package egress. A `deps=[...]` list is immutable to guest
code; pass a `DependencyManager(allow_runtime=True)` when guests may change
dependencies at runtime.

### 3. Persistence and an agent tool

```python
import asyncio

from marionette import FileStorage, LocalPython, Runtime


async def main() -> None:
    runtime = Runtime(storage=FileStorage(".marionette", layout="flat"))
    async with runtime:
        async with runtime.session(
            executor=LocalPython(workdir=".marionette/work")
        ) as session:
            result = await session.run(
                """
await artifacts.save("hello.json", {"message": "Hello from Marionette"})
await artifacts.save_file("input/notes.txt", name="notes.txt")  # bytes are read at the interpreter
"stored"
"""
            )
            result.raise_for_status()

            # Borrow the open session as an agent tool: shared interpreter and
            # capabilities, host-owned deadline, and it never closes the session.
            python_tool = session.as_tool()
            payload = await python_tool(code="await artifacts.load('hello.json')")
            print(payload["status"], payload["value"])


asyncio.run(main())
```

`Runtime()` keeps everything in memory for the life of the process. Supply
`storage=`, or use `Runtime.from_base(".marionette")` to configure
`FileStorage(layout="flat")` and load declarative tools from `base/tools`, when
artifacts, workflows, dependency configuration, and vector indexes must outlive
the process. Storage a caller supplies is never closed by the runtime.

### Manual session lifecycle

The async context manager is the recommended form; it delegates to `start()`
and `close()`. Drive them directly when a framework owns the surrounding
lifetime:

```python
session = runtime.session(executor=LocalPython(), sync_deps=False)
await session.start()  # idempotent; provisions configured deps unless sync_deps=False
try:
    result = await session.run("42")
    result.raise_for_status()
finally:
    await session.close()  # retiring a session is final; a closed session cannot reopen
```

## Explicit lifecycle and scoped streaming

A Runtime must be entered before a session is created. A session must be closed (the
async context manager is the recommended form), and an execution can never overlap
another execution in the same session:

```python
from marionette import LocalPython, Runtime
from marionette.results import collect_events


async def stream_once(runtime: Runtime) -> str:
    events = []
    async with runtime.session(executor=LocalPython()) as session:
        async with session.stream("print('progress')\n42") as stream:
            async for event in stream:
                events.append(event)

    result = collect_events(events)
    result.raise_for_status()
    return result.stdout
```

`session.run()` collects the same event stream and returns a `RunResult` with
`status`, `value`, `stdout`, `stderr`, `error`, and `events`. `session.stream()` is
intentionally a context manager: leaving it early or cancelling its caller cancels
the execution. A timeout retires that session and its worker; create a new session
instead of assuming an interpreter was silently reset.

## Results, failures, and agent tools

`result.raise_for_status()` is the concise success gate. It returns `None` when
`status == "ok"` and raises `marionette.RunError` otherwise. The exception keeps
the whole outcome reachable — `exc.result.value`, `exc.result.stdout`,
`exc.result.events`, plus `exc.kind`, `exc.message`, and `exc.traceback` — so
failure handling never has to re-run code to recover diagnostics:

```python
from marionette import RunError


try:
    (await session.run("1 / 0")).raise_for_status()
except RunError as exc:
    print(exc.kind, exc.message)      # execution: division by zero
    print(len(exc.result.events))     # the full event stream is still available
```

To hand the session to an agent framework, borrow it with `session.as_tool()`
(`RemoteSession.as_tool()` works the same for hosted runtimes). The borrowed
`CodeExecutionTool`:

- accepts only `code` in its input schema. The deadline is a host property —
  one timeout for every call, `60.0` seconds by default, and it must be a
  finite positive number. Agent input cannot extend it.
- returns a compact serialized result: `status`, `value`, `stdout`, `stderr`,
  and `error`. Pass `include_events=True` when a caller genuinely needs the
  event log; host code can produce the same payload with
  `marionette.agent_tool.serialize_run_result(result, include_events=True)`.
- never owns the session. Closing the session invalidates every borrowed tool.
  A call that exhausts the deadline retires the session like any other
  timeout, so the host must open a new session before further tool calls.

```python
python_tool = session.as_tool(name="marionette_python", timeout=120.0)
payload = await python_tool(code="await tools.ops.current_status(service='api')")
```

Inside guest code the same distinction holds: a final expression becomes
`value`, while `print()` output is captured as `stdout` events. A run that only
prints returns `value=None`.

### Async workflows and threads

Both native Python and Pyodide support guest-side `asyncio.gather`, `TaskGroup`,
async context managers, and async generators. Concurrent tasks can call tools and
invoke workflows within a single execution; the one-active-execution rule does
not serialize those calls.

Each execution runs in its own asyncio task context. Python globals persist
between executions, but pending tasks created during an execution are cancelled
and awaited before it completes, including tasks created by cleanup code.
Cleanup can await tools, save artifacts, and write captured stdout/stderr.
Await your workflow's tasks rather than using fire-and-forget background work.
Use `contextlib.aclosing` when leaving an async generator early if its finalizer
must finish before execution returns.

Guest-side cancellation and `asyncio.wait_for` do not retire the interpreter.
An uncaught guest `CancelledError` becomes an execution error. Cancelling a guest
awaiter does not cancel or roll back an already-dispatched host operation.
By contrast, `session.cancel()` and host-enforced execution deadlines terminate
the worker and retire the session; Python `finally` blocks are not guaranteed to
run during forced termination.

Thread behavior depends on the executor:

- **LocalPython and ModalPython:** `asyncio.to_thread` and `ThreadPoolExecutor` use real threads.
  A thread can call back into the interpreter's loop with
  `asyncio.run_coroutine_threadsafe`. Await or join thread work before returning;
  cancelling its asyncio awaiter does not stop a running thread.
- **Pyodide 0.29.3:** OS threads are unavailable. Submitting work directly to a
  `ThreadPoolExecutor` raises `RuntimeError`. More subtly, Pyodide's
  `run_in_executor` runs the function inline, so `asyncio.to_thread` can complete
  synchronous work but does **not** offload it or keep the event loop responsive.
  Blocking on a callback to that same loop can deadlock.

Choose native Python, locally or in a remote native worker, for workflows or
libraries that require real threading. Marionette does not emulate threads in
Pyodide. See [Pyodide's platform limitations](https://pyodide.org/en/0.29.3/usage/wasm-constraints.html).

## Runtime namespaces

Agent code receives these generated namespaces:

| Namespace | Purpose |
| --- | --- |
| `tools.*` | Configured CLI, HTTP, MCP, and Python tool bindings. |
| `artifacts.*` | Save or save files, load, list, search, export, import, and delete durable state. |
| `workflows.*` | Search, create, update, invoke, export, import, and delete workflows. |
| `deps.*` | Inspect configured dependencies and request environment-specific sync. |

The namespaces are guest-side facades over the host's typed service facades. They do
not expose raw stores or provider objects to the interpreter. Host applications can
also use `runtime.tools`, `runtime.artifacts`, `runtime.workflows`, and `runtime.deps`
for operations outside a code execution.

Opening a session provisions configured dependencies automatically (`sync_deps=True`
by default: Marionette runs `deps.sync()` in the interpreter, bounded by the
executor's startup deadline). Pass `sync_deps=False` to skip provisioning when you
preinstall packages yourself. Host-side dependency changes update configuration;
they never install into an already-open interpreter without a sync. Guest
`deps.add()` both updates the configuration and installs the package when runtime
changes are permitted, and raises on runtimes given an immutable `deps=[...]` list.

Example agent code:

```python
services = await artifacts.load("service-watchlist.json")
for service in services:
    status = await tools.github.get_service_status(service=service)
    await artifacts.save(f"handoffs/{service}.json", status)
```

## Tools and storage

Tools are application capabilities, not ambient imports. Recipe 2 above wires a
`PythonToolProvider`; the same `tools=[...]` list accepts `CLIToolProvider`,
`HTTPToolProvider`, and MCP providers. `Runtime.from_base()` additionally loads
declarative CLI, HTTP, and MCP definitions from `base/tools`. Validate and
inspect those definitions with:

```bash
marionette-tools validate .marionette/tools
marionette-tools inspect .marionette/tools
```

### MCP providers in Python

`MCPToolProvider` has two factories that own their MCP connection (connecting on
first use and closing when the runtime closes):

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

`stdio(namespace, command, args=(), *, env=None, cwd=None, timeout=30.0,
sse_read_timeout=300.0, description="", tags=("mcp",))` and
`streamable_http(namespace, url, headers=None, *, timeout=30.0,
sse_read_timeout=300.0, description="", tags=("mcp",))` — `timeout` is the
per-request/read deadline and `sse_read_timeout` the stream-idle deadline. A tool
requires parameters only when the MCP schema's `required` list says so. To manage
the connection yourself, construct `MCPToolProvider(namespace=..., session=...)`
around an already-connected MCP session.

### Dependency mutability belongs to the host

A `deps=[...]` list is a fixed, immutable-to-guest configuration. To let guest
code request package changes at runtime, pass an explicit manager:

```python
from marionette import DependencyManager, MemoryDependencyStore, Runtime

runtime = Runtime(
    deps=DependencyManager(
        store=MemoryDependencyStore(["packaging"]),
        allow_runtime=True,  # guest deps.add()/remove() then install or edit the list
    )
)
```

### Artifact persistence

Guest code saves values with `artifacts.save(name, data)` and files with
`artifacts.save_file(path, name=..., description=..., metadata=...)`; the
interpreter reads the file where it runs and only the bytes cross to the host.
Host code calls the same operations on the facade:

```python
record = await runtime.artifacts.save_file("reports/summary.pdf")  # name defaults to the basename
```

There is no separate register step. `save` and `save_file` are the only ways to
create an artifact, from guests, host facades, and MCP tools alike.

### Shared storage for a deployment

For a shared deployment, supply the caller-owned Redis storage explicitly. The
runtime owns stores it creates by default, but it does not close storage supplied by
the caller:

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

Artifacts, workflows, dependency state, and vector indexes then use the configured
storage backend. State promotion remains available through `marionette-store`.

## Execution environments and capability boundaries

Marionette deliberately does not claim that all execution modes provide the same
security boundary:

| Executor | Boundary and intended use |
| --- | --- |
| `LocalPython` | Native Python subprocess for trusted automation and development. Process isolation is not an adversarial sandbox. |
| `Pyodide` | Deno-hosted Python with the configured Deno file, network, and command restrictions. Use it when a local restricted environment is appropriate. |
| `RemotePython` | An executor that opens an authenticated worker channel to `SatelliteServer`; the initiating Runtime still owns tools, state, and policy. |
| `ModalPython` | Native Python in an owned Modal CPU sandbox, with guest networking blocked by default. Tools, state, and policy stay in the initiating Runtime. |

A container around `SatelliteServer` can add deployment-level process and filesystem
isolation. A deployment may choose gVisor or another container runtime, but Marionette
does not ship a separate gVisor adapter. Choose `ModalPython` for a managed cloud
sandbox rather than operating a satellite deployment yourself.

Native trusted execution and Pyodide are intentionally separate choices:

```python
from marionette import LocalPython, Pyodide, Runtime, Sandbox

native = Runtime()
restricted = Runtime()

# Choose the executor per session, after entering the Runtime.
async with restricted:
    async with restricted.session(
        executor=Pyodide(sandbox=Sandbox.locked()),
        timeout=30,
    ) as session:
        result = await session.run("2 + 2")
```
Package downloads require separate network permission. For a Pyodide session that
needs approved dependencies, use `Sandbox(network="deps-only")`; `Sandbox.locked()`
does not allow package downloads. An unsuccessful installation is reported as a
failure, not as an installed package.

### Modal CPU sandboxes

Install the optional SDK and configure host credentials once using Modal's CLI:

```bash
uv sync --extra modal
uv run modal token new
```

Then choose `ModalPython` when opening a session. No satellite server or deployment
step is required:

```python
import asyncio

from marionette import ModalPython, Runtime


async def main() -> None:
    async with Runtime() as runtime:
        async with runtime.session(executor=ModalPython(), timeout=30) as session:
            result = await session.run("sum(range(10))")
            result.raise_for_status()
            print(result.value)  # 45


asyncio.run(main())
```

Each session owns one sandbox and a persistent native Python interpreter. Globals
survive between executions in that session. Closing or retiring the session
terminates the sandbox and waits for Modal to confirm termination. Cleanup is
bounded; an unconfirmed cleanup raises `RemoteError` with the remote identity
instead of silently claiming success. The sandbox also has a finite maximum
lifetime, including if the host disappears.

Defaults are one CPU, 1 GiB of memory, a 900-second sandbox lifetime, a 300-second
startup deadline, and application name `marionette`. Configure these with `cpu`,
`memory`, `sandbox_timeout`, `startup_timeout`, and `app_name`. These are separate
from the per-execution `Session` timeout.

Guest networking is blocked by default, but approved host tool calls still work.
Set `block_network=False` to allow guest network access, including downloads from
`deps.sync()`. This is general egress permission, not a package-only allowlist.

Prefer baking dependencies into the sandbox image: pass an SDK `modal.Image`
through `image=` and open the session with `sync_deps=False`. A sandbox without
`block_network=False` has no implicit egress, so startup provisioning cannot
download the configured `deps`; with `sync_deps=True` and no network the session
fails at start and says to preinstall packages, permit downloads, or pass
`sync_deps=False`. Custom images must provide Python 3.12 or newer as `python`
on `PATH`.

Authentication uses the host's standard Modal SDK configuration. You can pass a
caller-owned `modal.Client` through `client=`; Marionette does not close that client
or forward host credentials into the guest. Sandbox-local files disappear with the
sandbox; use `artifacts.*` and `workflows.*` for state that must survive replacing it.

Live acceptance tests use billable CPU sandboxes and are opt-in:

```bash
MARIONETTE_RUN_MODAL_E2E=1 uv run --extra modal --extra testing pytest -q \
  tests/test_modal_executor.py tests/test_interpreter_async.py \
  tests/test_workflow_concurrency.py tests/test_guest_task_lifecycle.py -k modal
```


## Hosted runtimes: RemotePython versus RuntimeClient

`SatelliteServer` exposes two related but distinct uses:

1. **Remote worker execution.** Keep an initiating `Runtime` in the application and
   pass `RemotePython(server.url, token=...)` to `runtime.session()`. Host tool calls,
   storage, and policy stay in that initiating Runtime; only the interpreter runs on
   the worker service.
2. **A hosted Runtime.** Use `RuntimeClient.connect(server.url, token=...)` when the
   server owns the tools, storage, policy, and sessions. The client has the same
   session, run, scoped-stream, cancel, and `as_tool` contract, but it does not accept
   local providers or storage.

A server is explicit about both its host Runtime and worker factory:

```python
from marionette import LocalPython, Runtime, RuntimeClient, SatelliteServer

server_runtime = Runtime.from_base("/var/lib/marionette")
server = SatelliteServer(
    server_runtime,
    executor_factory=lambda: LocalPython(venv="managed"),
    auth_token="change-me",
)

async with server_runtime:
    await server.start()
    async with RuntimeClient.connect(server.url, token="change-me") as client:
        async with client.session(timeout=30) as session:
            result = await session.run("42")
            result.raise_for_status()
    await server.close()
```

`RemotePython` uses the authenticated `/worker` WebSocket channel. Hosted Runtime
operations and client sessions use the server's authenticated HTTP/WebSocket API;
`/health` is the public health probe. The server generates session IDs and never maps
an untrusted ID directly to a filesystem path.

The CLI preserves a useful container deployment shape:

```bash
MARIONETTE_AUTH_TOKEN=change-me \
  marionette-satellite serve \
  --host 0.0.0.0 \
  --port 8080 \
  --executor local \
  --redis-url redis://redis:6379/0 \
  --redis-prefix marionette \
  --workspace-id hosted-demo \
  --venv managed
```

`--executor local` (or `--executor pyodide`) is required, with the same
flag-compatibility rules as `marionette-mcp`; `/health` reports the selected
executor.

For an explicit Docker/Podman invocation plan rather than starting the service:

```bash
marionette-satellite plan \
  --image ghcr.io/example/marionette-runtime:latest \
  --runtime docker \
  --host-port 8080 \
  --container-port 8080 \
  --auth-token "$MARIONETTE_AUTH_TOKEN"
```

The plan is configuration output; it does not start a container or provide a new
execution adapter.

See `examples/hosted_deployment/` for Docker Compose plus Redis. The environment
variables `MARIONETTE_REDIS_URL`, `MARIONETTE_REDIS_PREFIX`,
`MARIONETTE_WORKSPACE_ID`, and `MARIONETTE_AUTH_TOKEN` are retained for deployment
configuration.

## MCP transport

The MCP integration uses the official `mcp.server.fastmcp.FastMCP` server and its
standard transports. It does not expose a private `/rpc`, `/tools`, or `/events`
protocol.

The CLI requires an explicit executor; there is no silent local default:

```bash
marionette-mcp \
  --base ~/.marionette \
  --executor local \
  --venv managed \
  --transport stdio
```

`--executor local` selects native Python and accepts `--venv`/`--python`.
`--executor pyodide` selects the Deno-hosted sandbox and accepts
`--deno-executable`/`--deno-dir`. Incompatible flags are rejected rather than
ignored. Omitting `--executor` requires `--remote-url`.

HTTP-only flags (`--host`, `--port`, `--http-auth-token`, and
`--insecure-local-dev`) require `--transport http`. MCP storage flags
`--redis-prefix` and `--workspace-id` require `--redis`. Satellite
`--work-root` applies only to `--executor local`.

An explicit `--startup-timeout` must be finite and positive and is honored
without increasing it. When omitted, it defaults to 30 seconds for local
Python or 120 seconds for Pyodide.

For Streamable HTTP with an inbound bearer token:

```bash
marionette-mcp \
  --base ~/.marionette \
  --executor local \
  --transport http \
  --host 127.0.0.1 \
  --port 8765 \
  --http-auth-token change-me
```

To expose a hosted Runtime instead of constructing a local one, connect the entire
MCP process to it. `--remote-url` rejects the local workspace and executor flags
(`--base`, `--redis*`, `--workspace-id`, `--tools`, `--executor`, `--venv`,
`--python`, `--startup-timeout`, `--deno-*`) because the hosted satellite
configures its own workspace and executor:

```bash
marionette-mcp \
  --remote-url https://runtime.example.com \
  --auth-token "$MARIONETTE_AUTH_TOKEN" \
  --transport http \
  --host 127.0.0.1 \
  --port 8765 \
  --http-auth-token local-client-token
```

The `--remote-url` path uses `RuntimeClient`; it is not a local executor shortcut.
MCP tools call the same typed facades and policy boundary as the Python SDK. The
`run_code` MCP tool accepts only `code`, runs under the host's 60-second
`CodeExecutionTool` deadline, and returns the compact result payload. The artifact
tool is `save_artifact(name, data, description, metadata)`; there is no register
tool and no tool that reads server-side file paths.

## Policy and audit

Use `middleware` for the boundary that covers code execution and all host operations;
use `tool_middleware` for provider-specific tool middleware. A denial is returned as
structured `ErrorInfo(kind="policy_denied", ...)` instead of being hidden behind a
transport-specific exception. `examples/production_policy.py` shows a tool policy,
explicit session lifetime, and audit evidence.

## Copilot SDK integration

`examples/copilot_sdk_agent/` exposes one `marionette_python` tool to GitHub Copilot
SDK. The example opens a scoped Session, borrows it with `session.as_tool()`, and
returns serialized `RunResult` data to Copilot (compact payload, `include_events=True`
because the adapter reports event-count telemetry). Its deterministic smoke path
consumes the same session's scoped stream. It supports:

- local `Runtime` + `LocalPython` (the executor is always explicit);
- an authenticated `RemotePython` worker (`--worker-url`), while local host policy
  remains authoritative;
- an authenticated hosted `RuntimeClient` (`--remote-url`);
- file or Redis-backed state; and
- the deterministic `--smoke` path without calling Copilot.

Startup validates configuration before allocating the runbook server, storage, or
Runtime, and tears down partial startup on failure. The Copilot turn ends on the
SDK's terminal events (`SessionErrorData`, `SessionShutdownData`, aborted idle)
with a meaningful error instead of waiting for idle forever.

Run the local smoke path:

```bash
uv run --extra copilot python examples/copilot_sdk_agent/agent.py --smoke
```

The hosted-client path expects a server configured with the same incident tools:

```bash
uv run --extra copilot python examples/copilot_sdk_agent/agent.py \
  --remote-url http://127.0.0.1:8765 \
  --auth-token "$MARIONETTE_AUTH_TOKEN" \
  --smoke
```

No Copilot, Redis, container, or vendor-specific executor is implied by the core
runtime; install only the extras used by the example.

## Examples

- `examples/quickstart.py` — declarative tool, artifact, workflow, dependency, and
  explicit local session lifecycle.
- `examples/production_policy.py` — provider policy middleware and audit evidence.
- `examples/copilot_sdk_agent/` — Copilot SDK tool integration with scoped streaming
  and local/worker/hosted-runtime choices.
- `examples/hosted_deployment/` — authenticated SatelliteServer deployment shape with
  Redis persistence and official health/client endpoints.

Marionette's goal is not to pretend every environment is equivalent. It is to make
ownership, capabilities, policy, state, and execution boundaries explicit enough that
an application can choose the right trade-off and move the same portable code between
them.
