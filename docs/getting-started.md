# Getting started

[Documentation](README.md)

Marionette is a portable code-mode runtime for agents. An agent writes ordinary async Python inside an explicit `Session`; the application owns the runtime, capabilities, state, policy, and execution location.

The main boundaries are:

- **Runtime** owns durable state, dependency configuration, and tool configuration.
- **Session** owns one interpreter and one active execution at a time. Microsandbox, Modal, and Sprite sessions also own their VM/container and native tools.
- **Executor** decides where that interpreter runs: `LocalPython`, `Pyodide`, `MicrosandboxPython`, `ModalPython`, `SpritePython`, or a remote worker through `RemotePython`.
- **RuntimeClient** connects to an already hosted Runtime. It is different from a remote worker transport.

Inside a session, agent code can call configured CLI, HTTP, MCP, or Python tools through generated `tools.*` bindings; save and load durable state through `artifacts.*`; create, search, and invoke reusable `workflows.*`; inspect or request dependency changes through `deps.*`; and use normal Python control flow, async I/O, and approved packages.

Each execution host mediates its capabilities. Applications can add Runtime middleware for code and storage operations, and configure providers together with tool policy through `ToolConfig`. See [execution environments](execution.md) before choosing a boundary.

## Install

Marionette requires Python 3.13 or newer. Install the core package plus any optional extras you need:

| Extra | Adds |
| --- | --- |
| `marionette` | Core runtime, `LocalPython`, `Pyodide`, MCP server, `SatelliteServer`, `RuntimeClient`, CLI tools |
| `marionette[redis]` | Shared `RedisStorage` for artifacts, workflows, dependencies, and vector indexes |
| `marionette[microsandbox]` | Local per-session microVMs via `MicrosandboxPython` (also requires Deno 2.9.6) |
| `marionette[modal]` | Managed Modal CPU sandboxes via `ModalPython` |
| `marionette[sprites]` | Ephemeral Sprite VMs via `SpritePython` |
| `marionette[semantic]` | Local sentence-transformer embeddings for `EmbeddingWorkflowSearch` |
| `marionette[otel]` | OpenTelemetry span tracing (`opentelemetry_middleware`, `OpenTelemetryAuditSink`) |
| `marionette[langchain]` | LangChain / Deep Agents `CodeMode` middleware |
| `marionette[pydantic-ai]` | Pydantic AI `code_toolset` |
| `marionette[openai-agents]` | OpenAI Agents SDK `openai_tools` |
| `marionette[copilot]` | GitHub Copilot SDK `copilot_tools` |

See [agent integrations](integrations.md) for registration and [examples](../examples/README.md) for runnable commands.

## Run the quickstart

The executable quickstart creates a declarative tool and uses the public Runtime and Session API. Run this command from the repository root:

```bash
uv run python examples/quickstart.py --workspace .marionette
```

Every session names its executor explicitly. To run the same patterns inside a local microVM, Modal sandbox, or Sprite VM instead of `LocalPython`, see [execution environments](execution.md) and [Modal sandboxes](modal.md).

## Reuse one interpreter across executions

```python
import asyncio

from marionette import LocalPython, Runtime


async def main() -> None:
    runtime = Runtime()  # in-memory artifacts, workflows, and dependencies
    async with runtime:
        async with runtime.session(executor=LocalPython()) as session:
            result = await session.run("value = 2 + 2")
            result.raise_for_status()
            result = await session.run("value * 3")  # globals persist between executions
            result.raise_for_status()
            print(result.value)  # 12


asyncio.run(main())
```

A run's `value` is the value of its final expression; printed output arrives separately as `stdout`. `raise_for_status()` returns the `RunResult` on success (so `(await session.run("value * 3")).raise_for_status().value` chains directly) and raises `marionette.RunError` otherwise. The exception carries the full result for inspection.

## Add a Python tool and dependencies

Pass ordinary Python functions directly to `ToolConfig.local` for `LocalPython` or local `Pyodide` sessions: pass a list for the default `app` namespace, or a dict to group them under custom namespaces.

```python
import asyncio

from marionette import LocalPython, Runtime, ToolConfig


async def current_status(service: str) -> dict:
    """Return current health for a service."""
    return {"service": service, "state": "healthy"}


async def main() -> None:
    runtime = Runtime(
        tools=ToolConfig.local({"ops": [current_status]}),
        deps=["packaging"],  # installed into the interpreter when the session starts
    )
    async with runtime:
        async with runtime.session(executor=LocalPython()) as session:
            value = (
                await session.run(
                    """
import packaging.version
status = await tools.ops.current_status(service="checkout")
{"service": status["service"], "state": status["state"], "major": packaging.version.Version("24.0").major}
"""
                )
            ).raise_for_status().value
            print(value)


asyncio.run(main())
```

Host code discovers and calls the same tools through the open session's `session.tools`
facade. Providers are initialized when the first local session starts and remain shared until
the Runtime closes.

When tools should load from files, use `Runtime(tools=ToolConfig.directory("./tool-definitions"))`
or `Runtime(tools=ToolConfig.factory("backend_tools:make_tools"))`. These portable configurations
also work with VM/container executors. The [tool configuration guide](capabilities.md#configure-tools)
explains directories, factory modules, and middleware.

Opening a session provisions configured dependencies by running `deps.sync()` inside the interpreter, bounded by the executor's startup deadline. Pass `sync_deps=False` to `runtime.session()` when you manage packages yourself or the executor has no package egress. A `deps=[...]` list is immutable to guest code; pass a `DependencyManager(allow_runtime=True)` when guests may change dependencies at runtime.

## Persist artifacts and expose a session as an agent tool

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
from pathlib import Path

await artifacts.save("hello.json", {"message": "Hello from Marionette"})
Path("input").mkdir(parents=True, exist_ok=True)
Path("input/notes.txt").write_text("A note from the interpreter", encoding="utf-8")
await artifacts.save_file("input/notes.txt", name="notes.txt")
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

`Runtime()` keeps state in memory for the life of the process. Supply `storage=`, or use
`Runtime.from_base(".marionette")` to configure `FileStorage(layout="flat")` when artifacts,
workflows, dependency configuration, and vector indexes must outlive the process.
`from_base` also creates and selects `base/tools` as a declarative tool directory.
Passing an explicit `tools=ToolConfig.local(...)`, `.directory(...)`, or `.factory(...)`
replaces that automatic selection rather than adding to it. Definitions and factory modules
load when a session starts, not when the Runtime opens.
Storage supplied by the caller is never closed by the Runtime.

## Manage a session manually

The async context manager is the recommended form; it delegates to `start()` and `close()`. Drive them directly when a framework owns the surrounding lifetime:

```python
session = runtime.session(executor=LocalPython(), sync_deps=False)
await session.start()  # idempotent; provisions configured deps unless sync_deps=False
try:
    result = await session.run("42")
    result.raise_for_status()
finally:
    await session.close()  # retiring a session is final; a closed session cannot reopen
```

Continue with [runtime lifecycle and execution results](runtime.md), [capabilities and storage](capabilities.md), or [execution environments](execution.md).
