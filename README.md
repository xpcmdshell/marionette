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

A minimal embedding looks like this:

```python
from marionette import LocalPython, Runtime


async def run() -> dict:
    runtime = Runtime.from_base(".marionette", allow_runtime_deps=False)
    async with runtime:
        async with runtime.session(
            executor=LocalPython(workdir=".marionette/work", venv="managed"),
            timeout=30,
        ) as session:
            result = await session.run(
                """
message = "Hello from Marionette"
slug = await tools.text.slugify(text=message)
await artifacts.save("hello.json", {"message": message, "slug": slug})
{"slug": slug, "artifact": await artifacts.load("hello.json")}
"""
            )
            if result.status != "ok":
                raise RuntimeError(result.error.message if result.error else "execution failed")
            return result.value
```

`Runtime.from_base()` configures `FileStorage(layout="flat")` under the supplied
base directory and loads declarative tools from `base/tools`. It does not select an
executor. Choose the executor when creating a session so the same application code
can move between trusted native execution, Pyodide, Modal, and a remote worker.

## Explicit lifecycle and scoped streaming

A Runtime must be entered before a session is created. A session must be closed (the
async context manager is the recommended form), and an execution can never overlap
another execution in the same session:

```python
from marionette import LocalPython, Runtime
from marionette.results import collect_events


async def stream_once(runtime: Runtime) -> str:
    events = []
    async with runtime.session(executor=LocalPython(venv="managed")) as session:
        async with session.stream("print('progress')\n42") as stream:
            async for event in stream:
                events.append(event)

    result = collect_events(events)
    if result.status != "ok":
        raise RuntimeError(result.error.message if result.error else "execution failed")
    return result.stdout
```

`session.run()` collects the same event stream and returns a `RunResult` with
`status`, `value`, `stdout`, `stderr`, `error`, and `events`. `session.stream()` is
intentionally a context manager: leaving it early or cancelling its caller cancels
the execution. A timeout retires that session and its worker; create a new session
instead of assuming an interpreter was silently reset.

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
| `artifacts.*` | Save, load, list, search, export, import, and delete durable state. |
| `workflows.*` | Search, create, update, invoke, export, import, and delete workflows. |
| `deps.*` | Inspect configured dependencies and request environment-specific sync. |

The namespaces are guest-side facades over the host's typed service facades. They do
not expose raw stores or provider objects to the interpreter. Host applications can
also use `runtime.tools`, `runtime.artifacts`, `runtime.workflows`, and `runtime.deps`
for operations outside a code execution.

Host-side dependency changes update package configuration; they do not install into
an existing interpreter. Use `await deps.sync()` inside a session, or open it with
`sync_deps=True`, to install approved packages. Guest `deps.add()` both updates the
configuration and installs the package when runtime changes are permitted.

Example agent code:

```python
services = await artifacts.load("service-watchlist.json")
for service in services:
    status = await tools.github.get_service_status(service=service)
    await artifacts.save(f"handoffs/{service}.json", status)
```

## Tools and storage

Tools are application capabilities, not ambient imports. Providers can be supplied
as Python objects:

```python
from marionette import PythonToolProvider, Runtime


async def current_status(service: str) -> dict:
    return {"service": service, "state": "healthy"}


runtime = Runtime(tools=[
    PythonToolProvider(
        namespace="ops",
        functions={"current_status": current_status},
    ),
])
```

`Runtime.from_base()` additionally loads declarative CLI, HTTP, and MCP definitions
from `base/tools`. Validate and inspect those definitions with:

```bash
marionette-tools validate .marionette/tools
marionette-tools inspect .marionette/tools
```

A file-backed runtime is convenient for local development:

```python
runtime = Runtime.from_base(".marionette")
```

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
            if result.status != "ok":
                raise RuntimeError(result.error)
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
Alternatively, pass an SDK `modal.Image` through `image=` with dependencies
preinstalled; image builds are separate from guest network policy. Custom images
must provide Python 3.12 or newer as `python` on `PATH`.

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
  --redis-url redis://redis:6379/0 \
  --redis-prefix marionette \
  --workspace-id hosted-demo \
  --venv managed
```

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

For a local Runtime over stdio:

```bash
marionette-mcp \
  --base ~/.marionette \
  --executor local \
  --venv managed \
  --transport stdio
```

For Streamable HTTP with an inbound bearer token:

```bash
marionette-mcp \
  --base ~/.marionette \
  --transport http \
  --host 127.0.0.1 \
  --port 8765 \
  --http-auth-token change-me
```

To expose a hosted Runtime instead of constructing a local one, connect the entire
MCP process to it:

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
MCP tools call the same typed facades and policy boundary as the Python SDK.

## Policy and audit

Use `middleware` for the boundary that covers code execution and all host operations;
use `tool_middleware` for provider-specific tool middleware. A denial is returned as
structured `ErrorInfo(kind="policy_denied", ...)` instead of being hidden behind a
transport-specific exception. `examples/production_policy.py` shows a tool policy,
explicit session lifetime, and audit evidence.

## Copilot SDK integration

`examples/copilot_sdk_agent/` exposes one `marionette_python` tool to GitHub Copilot
SDK. The example opens a scoped Session, borrows it with `session.as_tool()`, and
returns serialized `RunResult` data to Copilot. Its deterministic smoke path consumes
the same session's scoped stream. It supports:

- local `Runtime` + `LocalPython`;
- an authenticated `RemotePython` worker (`--worker-url`), while local host policy
  remains authoritative;
- an authenticated hosted `RuntimeClient` (`--remote-url`);
- file or Redis-backed state; and
- the deterministic `--smoke` path without calling Copilot.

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
