# Modal CPU sandboxes

[Documentation](README.md)

Install the optional SDK and configure host credentials once using Modal's CLI. Run these commands from the repository root:

```bash
uv sync --extra modal
uv run modal token new
```

Then choose `ModalPython` when opening a session. No satellite server or deployment step is required:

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

Each session owns one sandbox and a persistent native Python interpreter. Globals survive between executions in that session. Closing or retiring the session terminates the sandbox and waits for Modal to confirm termination. Cleanup is bounded; an unconfirmed cleanup raises `RemoteError` with the remote identity instead of silently claiming success. The sandbox also has a finite maximum lifetime, including if the host disappears.

Worker connection errors include the sandbox identity and available stderr diagnostics.
If diagnostics cannot be retrieved, the original connection error is still reported and the
sandbox is cleaned up.

## Resource and timeout defaults

Defaults are one CPU, 1 GiB of memory, a 900-second sandbox lifetime, a 300-second startup deadline, and application name `marionette`. Configure these with `cpu`, `memory`, `sandbox_timeout`, `startup_timeout`, and `app_name`. These are separate from the per-execution `Session` timeout.

## Network and dependency access

`ModalPython` is a disposable remote container runtime with normal guest network access. Host tool calls still pass through the initiating Runtime's policy middleware, but direct guest HTTP requests, sockets, and subprocess networking do not. There is no `block_network` option.

Configured dependencies are provisioned before the session starts by default, and `deps.sync()` can download packages during execution. To preinstall dependencies instead, pass an SDK `modal.Image` through `image=` and open the session with `sync_deps=False`. Custom images must provide Python 3.12 or newer as `python` on `PATH`.

## Authentication and persistent state

Authentication uses the host's standard Modal SDK configuration. You can pass a caller-owned `modal.Client` through `client=`; Marionette does not close that client or forward host credentials into the guest. Sandbox-local files disappear with the sandbox; use `artifacts.*` and `workflows.*` for state that must survive replacing it.

The host connects to the worker over an authenticated WebSocket using a Modal Connect Token. The channel carries the same framed MessagePack packets as other remote workers, without routing bulk data through Modal's execution logs. The worker relay accepts one owner connection and exits when that connection closes; the host remains responsible for confirming sandbox termination.

## Live acceptance tests

Live acceptance tests use billable CPU sandboxes and are opt-in. Run this command from the repository root:

```bash
MARIONETTE_RUN_MODAL_E2E=1 uv run --extra modal --extra testing pytest -q \
  tests/test_modal_executor.py tests/test_interpreter_async.py \
  tests/test_workflow_concurrency.py tests/test_guest_task_lifecycle.py -k modal
```
