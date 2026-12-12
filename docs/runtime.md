# Runtime lifecycle and execution

[Documentation](README.md)

A `Runtime` must be entered before a session is created. A session must be closed; the async context manager is the recommended form. Executions can never overlap within the same session.

Entering the Runtime opens its shared state, not its tools. The first `LocalPython` or local
`Pyodide` session initializes the application-local tool registry under the session's startup
deadline. That registry is shared by local sessions and closes with the Runtime. Microsandbox,
Modal, and Sprite sessions each load their own tools inside the VM/container and close them with
the session. See [tool configuration](capabilities.md#configure-tools) for `ToolConfig.local`,
`.directory`, and `.factory`.

## Stream one execution

```python
from marionette import LocalPython, Runtime


async def stream_once(runtime: Runtime) -> str:
    async with runtime.session(executor=LocalPython()) as session:
        async with session.stream("print('progress')\n42") as stream:
            async for event in stream:
                if event.kind == "stdout":
                    print(event.data["text"], end="")

    return stream.result.raise_for_status().stdout
```

`session.run()` collects the same event stream and returns a `RunResult` with `status`, `value`, `stdout`, `stderr`, `error`, and `events`. `session.stream()` is a context manager so that leaving it early or cancelling its caller cancels the execution.

A timeout retires the session and its worker. Create a new session rather than assuming the interpreter was reset. Closing a `SpritePython` session also destroys its owned Sprite and guest filesystem, so neither Python state nor guest-local files survive that session. Host artifacts and workflows remain separate and follow the Runtime's storage lifetime. An injected Sprite SDK client is borrowed and remains the caller's responsibility; Marionette closes only clients it creates.

Use `session.tools` to discover or call tools without executing a Python script. This is the
SDK tool facade for every executor, and the same facade is available on `RemoteSession`.
It addresses the application-local registry for local executors or the native tools inside
the selected VM/container for Microsandbox, Modal, and Sprite.

```python
async with runtime.session(executor=LocalPython()) as session:
    available = await session.tools.list()
    matches = await session.tools.search("release")
```

Cancelling an in-flight backend SDK tool call retires its session because the tool may still be
performing side effects. Completed tool calls are not rolled back.

## Handle results and failures

`result.raise_for_status()` is the concise success gate. It returns the result when `status == "ok"` and raises `marionette.RunError` otherwise. The exception retains the entire outcome, including `exc.result.value`, `exc.result.stdout`, and `exc.result.events`, as well as `exc.kind`, `exc.message`, and `exc.traceback`. Failure handling therefore does not need to rerun code to recover diagnostics.

```python
from marionette import RunError


try:
    (await session.run("1 / 0")).raise_for_status()
except RunError as exc:
    print(exc.kind, exc.message)   # execution: division by zero
    print(len(exc.result.events))  # the full event stream is still available
```

Inside guest code, a final expression becomes `value`, while `print()` output is captured as `stdout` events. A run that only prints returns `value=None`.

## Borrow a session as an agent tool

For agent loops that need serialized calls, a built-in `reset_session` tool after timeouts, and a ready-to-append system prompt guide, open an `AgentSession` via `runtime.agent_session(executor=...)` (or `client.agent_session()` for hosted runtimes):

```python
async with runtime.agent_session(executor=LocalPython(), timeout=120.0) as agent:
    python_tool, reset_tool = agent.as_tools()
    prompt_guide = agent.instructions  # append to your agent's system prompt
    payload = await python_tool(code="await tools.ops.current_status(service='api')")
```

To plug an `AgentSession` directly into LangChain, Deep Agents, Pydantic AI, OpenAI Agents SDK,
or GitHub Copilot SDK, see [agent framework integrations](integrations.md). From application code,
`AgentSession` also exposes the same `tools` facade (`list()`, `search()`, `call()`), plus
`run()`, `stream()`, `invoke_workflow()`, and `cancel()`, all serialized against the active
interpreter. Exit any active `stream()` context before starting another call or resetting.

`AgentSession` still retires the underlying interpreter on timeout rather than silently resetting state; callers or agents call `await agent.reset()` or `await reset_tool()` explicitly to start a fresh interpreter.

To borrow a single unmanaged session directly instead, use `session.as_tool()` (or `RemoteSession.as_tool()`). The borrowed `CodeExecutionTool`:

- Accepts only `code` in its input schema. The deadline is a host property: if omitted, it inherits the session's configured timeout (or defaults to `60.0` seconds if neither is set), and agent input cannot extend it.
- Returns a compact serialized result containing `status`, `value`, `stdout`, `stderr`, and `error`. Pass `include_events=True` when the caller needs the event log. Host code can produce the same payload with `marionette.agent_tool.serialize_run_result(result, include_events=True)`.
- Exposes `tool.instructions` (and standalone `marionette.agent_instructions(tool_name=..., reset_tool_name=...)`) for embedding Marionette's namespace guide in your agent's prompt.
- Never owns the session. Closing the session invalidates every borrowed tool. A call that exhausts the deadline retires the session like any other timeout, so the host must open a new session before making more tool calls.

```python
python_tool = session.as_tool(name="marionette_python", timeout=120.0)
payload = await python_tool(code="await tools.ops.current_status(service='api')")
```

### Opt-in output budgeting with artifact auto-spill

To protect LLM context windows from oversized return values or stdout dumps, pass an explicit `OutputBudget` to `runtime.agent_session(..., output_budget=...)`, `session.as_tool(..., output_budget=...)`, or `create_mcp_server(..., output_budget=...)`:

```python
from marionette import OutputBudget

budget = OutputBudget(max_value_bytes=32_768, max_stdout_bytes=16_384)
async with runtime.agent_session(executor=LocalPython(), output_budget=budget) as agent:
    ...
```

When a field exceeds its budget, Marionette saves the full payload as a durable artifact (preserving structured Python data for `value`) and returns a shape-aware preview plus an `artifacts.load(...)` hint under `payload["spilled"]`.

### Configure workspaces with `marionette.toml`

Use a declarative `marionette.toml` manifest to share workspace storage, explicit `[executor]`, `[sandbox]` path grants, `[tools]`, `[deps]`, `[policy]` rules/budgets/audit sinks, and `[output_budget]` across Python code (`Runtime.from_config("marionette.toml")`), `marionette-mcp --config marionette.toml`, and `marionette-satellite serve --config marionette.toml`. Strings support strict `${ENV_VAR}` expansion and fail closed if a referenced environment variable is unset.

### Pre-warm pristine sessions with `SessionPool`

For interactive applications where venv/Pyodide/VM startup adds unwanted first-turn latency, use `runtime.session_pool(executor_factory=..., min_warm=1, max_warm=4, idle_ttl=300)`:

```python
async with runtime.session_pool(
    executor_factory=lambda: Pyodide(),
    min_warm=2,
    max_warm=4,
    idle_ttl=300,
) as pool:
    async with pool.acquire(context={"user_id": "alice"}) as session:
        result = (await session.run("1 + 1")).raise_for_status()
```

`SessionPool` only holds pristine, never-executed sessions, binds the caller's `context` once before first execution, destroys every claimed session on exit (never returning used state to the pool), and reclaims all idle warm sessions when closed.

## Concurrency and async cleanup

Both native Python and Pyodide support guest-side `asyncio.gather`, `TaskGroup`, async context managers, and async generators. Concurrent tasks can call tools and invoke workflows within a single execution; the one-active-execution rule does not serialize those calls.

Each execution runs in its own asyncio task context. Python globals persist between executions, but pending tasks created during an execution are cancelled and awaited before it completes, including tasks created by cleanup code. Cleanup can await tools, save artifacts, and write captured stdout or stderr.

Await workflow tasks instead of starting fire-and-forget background work. Use `contextlib.aclosing` when leaving an async generator early if its finalizer must finish before execution returns.

Guest-side cancellation and `asyncio.wait_for` do not retire the interpreter. An uncaught guest `CancelledError` becomes an execution error. Cancelling a guest awaiter does not cancel or roll back an already-dispatched host operation.

By contrast, `session.cancel()` and host-enforced execution deadlines terminate the worker and retire the session. Python `finally` blocks are not guaranteed to run during forced termination.

## Thread behavior by executor

- **LocalPython:** `asyncio.to_thread` and `ThreadPoolExecutor` use real threads. A thread can call back into the interpreter's loop with `asyncio.run_coroutine_threadsafe`. Await or join thread work before returning; cancelling its asyncio awaiter does not stop a running thread.
- **Pyodide 0.29.3, including Microsandbox, Modal, and Sprite scripts:** OS threads are unavailable. Submitting work directly to a `ThreadPoolExecutor` raises `RuntimeError`. Pyodide's `run_in_executor` runs the function inline, so `asyncio.to_thread` can complete synchronous work but does not offload it or keep the event loop responsive. Blocking on a callback to that same loop can deadlock. Native Python tools in the VM or container can use real threads independently of the script interpreter.

Choose native Python, locally or in a remote native worker, for workflows or libraries that require real threading. Marionette does not emulate threads in Pyodide. See [Pyodide's platform limitations](https://pyodide.org/en/0.29.3/usage/wasm-constraints.html).

## Logging

Marionette attaches a `logging.NullHandler()` to the `marionette` logger so it produces no log output unless your application configures logging. To capture diagnostic records (for example, `SatelliteServer` worker startup failures under `marionette.satellite`), configure a handler and level on the `marionette` logger:

```python
import logging

logging.getLogger("marionette").setLevel(logging.INFO)
```

See [execution environments and capability boundaries](execution.md) when choosing an executor.
