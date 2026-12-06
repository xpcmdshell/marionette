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

Each session owns one sandbox, a persistent Deno/Pyodide interpreter, and its native tools. Globals survive between executions in that session. Closing or retiring the session terminates the sandbox and waits for Modal to confirm termination. Cleanup is bounded; an unconfirmed cleanup raises `RemoteError` with the remote identity instead of silently claiming success. The sandbox also has a finite maximum lifetime, including if the host disappears.

Worker connection errors include the sandbox identity and available stderr diagnostics.
If diagnostics cannot be retrieved, the original connection error is still reported and the
sandbox is cleaned up.

## Resource and timeout defaults

Defaults are one CPU, 1 GiB of memory, a 900-second sandbox lifetime, a 300-second startup deadline, and application name `marionette`. Configure these with `cpu`, `memory`, `sandbox_timeout`, `startup_timeout`, and `app_name`. These are separate from the per-execution `Session` timeout.

## Script permissions and native tools

`ModalPython` uses the same `Sandbox` configuration as local Pyodide and Microsandbox.
The default `Sandbox.locked()` gives scripts a private virtual filesystem and denies direct
network and subprocess access. Use `Sandbox(fs="real")` to share ordinary container files with
native tools, or grant script network and command access explicitly.

Tools run natively inside the container, outside Deno's script restrictions. The container
retains normal network access. Select tool definitions on the Runtime, and the image and
permissions on `ModalPython`:

```python
import os
import modal
from marionette import ModalPython, Runtime, Sandbox, ToolConfig

image = modal.Image.debian_slim(python_version="3.13").apt_install("ripgrep")
runtime = Runtime(tools=ToolConfig.directory("./tool-definitions"))
executor = ModalPython(
    image=image,
    sandbox=Sandbox(fs="real"),
    env={"SEARCH_TOKEN": os.environ["SEARCH_TOKEN"]},
)
async with runtime:
    async with runtime.session(executor=executor) as session:
        print(await session.tools.list())
```

The selected directory contains Marionette YAML/JSON definitions, not copies of installed
executables. Install native executables and Python tool dependencies in `image`. Custom images
must use Linux with glibc and provide Python 3.13 or newer as `python` on `PATH`, including
`venv`/`ensurepip`. Their native Python packages remain available to tools.

Use `workspace` for explicitly supplied source/data. For Python providers or tool middleware,
select `Runtime(tools=ToolConfig.factory("backend_tools:make_tools"))`. Install that factory
module in the image or include it in the workspace. The factory is imported in the container
when the session starts and returns a `ToolRegistry` with its providers and tool middleware.
It may be async. See the [factory example](execution.md#configure-tools-on-the-vm).

Workspace files are copied, not mounted or synchronized back. Hidden regular files are included;
symlinks and special files inside uploaded directories are rejected. Only upload directories you
intend to disclose.
Explicit `env` values are injected at sandbox startup, not baked into image layers.
Application middleware still governs code and storage operations, but not container-local tools.

## Dependencies and migration from native scripts

Agent code runs in Pyodide, not native CPython. Native extension and threading limitations apply
to scripts, but not to native tools. Image-installed Python packages are for tools, not script
imports. See [thread behavior](runtime.md#thread-behavior-by-executor).

`Runtime(deps=...)` and `deps.sync()` install Pyodide-compatible script packages. Package downloads
need `Sandbox(network="deps-only")` or `"allow"`. `sync_deps=False` skips synchronization; it does
not expose the image's native packages to scripts.

Marionette builds its pinned Deno/Pyodide runtime and native host dependencies into the image.
Builds need package-download access, independently of script permissions. Deno is not required
on the application machine.

## Authentication and persistent state

Authentication uses the host's standard Modal SDK configuration. You can pass a caller-owned `modal.Client` through `client=`; Marionette does not close that client or forward host credentials into the guest. Sandbox-local files disappear with the sandbox; use `artifacts.*` and `workflows.*` for state that must survive replacing it.

The host connects to the worker over an authenticated WebSocket using a Modal Connect Token. The channel carries the same framed MessagePack packets as other remote workers, without routing bulk data through Modal's execution logs. The worker relay accepts one owner connection and exits when that connection closes; the host remains responsible for confirming sandbox termination.

## Live acceptance tests

Live acceptance tests use billable CPU sandboxes and are opt-in. Run this command from the repository root:

```bash
MARIONETTE_RUN_MODAL_E2E=1 uv run --extra modal --extra testing pytest -q \
  tests/test_modal_executor.py tests/test_cloud_frontends.py
```
