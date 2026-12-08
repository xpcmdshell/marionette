# Execution environments

[Documentation](README.md)

Marionette deliberately does not claim that every execution mode provides the same security boundary. Your host `Runtime` owns durable storage (`artifacts`, `workflows`, `deps`) and policy middleware. On isolated VM and cloud backends (`MicrosandboxPython`, `ModalPython`, `SpritePython`), agent scripts run in Pyodide alongside a native tool host inside the same sandbox, while state calls return to your host `Runtime`. On local backends (`LocalPython`, `Pyodide`), tools run in the application process.

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/architecture-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="assets/architecture-light.svg">
    <img alt="Marionette architecture: Host Runtime owns durable Storage while each isolated Session runs Pyodide scripts alongside a native Tool Host" src="assets/architecture-light.svg" width="100%">
  </picture>
</p>

| Executor | Boundary and intended use |
| --- | --- |
| `LocalPython` | Native Python subprocess for trusted automation and development. Process isolation is not an adversarial sandbox. |
| `Pyodide` | Deno-hosted Python with the configured Deno file, network, and command restrictions. Use it when a local restricted environment is appropriate. |
| `MicrosandboxPython` | Deno/Pyodide scripts and native tools in a fresh local microVM per session. Deno restricts scripts; explicit tools have the VM's authority, not the application's. |
| `RemotePython` | An authenticated worker channel to `SatelliteServer`. State stays in the initiating Runtime; the satellite operator configures any backend-native tools. |
| `ModalPython` | Deno/Pyodide scripts and native tools in an owned, disposable Modal CPU container. Deno restricts scripts; explicit tools have container authority. |
| `SpritePython` | Deno/Pyodide scripts and native tools in an owned Sprite VM. Deno restricts scripts; explicit tools have VM authority. |

Configure tools once with `Runtime(tools=ToolConfig.local(...))` for inline local providers,
or use `ToolConfig.directory(...)` and `ToolConfig.factory(...)` for portable sources.
Discover and call them through the open session's `session.tools` facade. The
[tool configuration guide](capabilities.md#configure-tools) covers these choices, and
[hosted runtimes](deployment.md) explains tool configuration when using `RemotePython`.

## Local Python environment ownership

`LocalPython()` creates a fresh Marionette-owned venv and removes it when the connection closes.
It never discovers, adopts, or clears an existing `.venv` in the working directory. Supplying
`workdir` controls the guest's working directory, not ownership of any environment inside it.

```python
from marionette import LocalPython

default = LocalPython()
located = LocalPython(venv_path="/path/for/a/new/worker-venv")
supplied = LocalPython(python="/path/to/my-project/.venv/bin/python")
```

`venv_path` chooses the location of a new owned environment. It must not already exist and is
removed on close. `python` instead selects a caller-owned interpreter, whose environment is never
removed. The two options are mutually exclusive.

Marionette installs worker dependencies automatically, using its bundled uv for native environments.
A supplied venv does not need pip installed. A supplied non-venv interpreter must already contain
the required MessagePack version: Marionette never installs into system Python. Guest-requested
package installation also requires a venv.

## Share files with native tools

`Pyodide`, `MicrosandboxPython`, `ModalPython`, and `SpritePython` use one filesystem setting,
`Sandbox(fs=...)`:

| Mode | Script and native-tool files |
| --- | --- |
| `"vfs"` (default) | Scripts use a private Pyodide filesystem. Native tools cannot read those working files, and scripts do not gain native filesystem access. |
| `"real"` | Scripts and native tools use the same ordinary files at identical absolute POSIX paths, with the interpreter's working directory matching the native execution host's. |

For example, enable sharing inside a disposable VM, or explicitly grant local-host access:

```python
from marionette import MicrosandboxPython, Pyodide, Sandbox

vm = MicrosandboxPython(sandbox=Sandbox(fs="real"), network="none")
local = Pyodide(sandbox=Sandbox(fs="real"))
```

Pass the chosen executor to `runtime.session(executor=...)`. Use `real` when a script writes a
configuration or data file and a native tool needs to open that same path, or when the script needs
to read a tool's output file. With local Pyodide, the execution host is the local machine, so this
grants broad access to its ordinary files. With Microsandbox, Modal, or Sprite, the execution
host is only the selected VM or container. Application-host files are not mounted into it,
and a copied workspace is not synchronized back.
On a satellite, paths refer to the satellite's execution host, not the connecting client's machine.

`Sandbox.locked()` selects `vfs` and denies script network and subprocess access.
`Sandbox.open()` selects `real` and allows those operations too. Selecting `real` alone leaves
network and subprocess access denied. Explicit tools retain their native authority in either
filesystem mode, so configure tool access separately.

For scoped host directory access without opening the entire filesystem, stay in `fs="vfs"` and
pass `read_paths` (read-only) and/or `write_paths` (read-write) on POSIX hosts:

```python
sandbox = Sandbox(
    fs="vfs",
    read_paths=["./datasets"],
    write_paths=["./exports"],
)
```

Deno enforces `--allow-read` / `--allow-write` at the runtime boundary and Pyodide mounts only
those directories; writes to `read_paths` raise `PermissionError`.

Real mode shares existing ordinary top-level directories, including `/tmp`, `/etc`, and workspace
directories. It is intended for file handoff, not full native filesystem parity:

- The execution host must be POSIX. Non-POSIX execution hosts are rejected rather than translating paths.
- Root-level files and newly created top-level directories are not automatically shared.
- Renaming between mounted top-level directories can raise `EXDEV`. For atomic replacement, create
  the temporary file beside its destination and use `os.replace()`.
- `/lib`, `/dev`, `/proc`, and `/sys` are not native mounts.

In `real` mode, `artifacts.path` also provides shared working copies for native tools. Persistence
still goes through `artifacts.save()` or `artifacts.save_file()`, not arbitrary file edits.
See [artifact working copies](capabilities.md#work-with-artifact-files) for the handoff pattern.

## Run a job in a local Microsandbox microVM

Each session gets its own microVM, Deno/Pyodide interpreter, native tool processes, and writable
disk. Tools run inside that VM, outside Deno's script restrictions. Artifacts, workflow definitions,
and dependency configuration stay in the application's Runtime storage.

Install the optional SDK integration and [Deno 2.9.6](https://github.com/denoland/deno/releases/tag/v2.9.6)
on the application host:

```bash
pip install 'marionette[microsandbox]'
```

Microsandbox runs local microVMs on macOS (Apple Silicon) and Linux (KVM). The SDK backend must
resolve to local; cloud selection fails before provisioning, and no cloud account or host
filesystem mount is required.

```python
import asyncio

from marionette import MicrosandboxPython, Runtime


async def main() -> None:
    executor = MicrosandboxPython(
        image="python:3.13-slim",
        cpus=2,
        memory_mb=2048,
        network="none",
    )
    async with Runtime() as runtime:
        async with runtime.session(executor=executor) as session:
            result = await session.run("6 * 7")
            result.raise_for_status()
            print(result.value)


asyncio.run(main())
```

`cpus` and `memory_mb` must be positive. These limit VM resources, not application memory used for
unconsumed output. Closing the session, cancelling its execution, or reaching an execution timeout
destroys the VM. A replacement session gets a fresh interpreter, tool host, and disk. VMs are not
pooled across jobs or agents. Acknowledged artifact and workflow writes retain the configured
Runtime store's durability even if the VM fails.

### Configure tools on the VM

Select declarative tool definitions on the Runtime:

```python
from marionette import MicrosandboxPython, Runtime, ToolConfig

runtime = Runtime(tools=ToolConfig.directory("./tool-definitions"))
executor = MicrosandboxPython(network="none")

async with runtime:
    async with runtime.session(executor=executor) as session:
        print(await session.tools.list())
```

The directory contains YAML or JSON describing the commands, HTTP endpoints, or MCP servers to
expose. Marionette copies those definitions into each VM and loads them there. Install the tools'
CLI executables and native Python dependencies in the selected image.

Use `workspace=path` on `MicrosandboxPython` to upload optional source code and data into the
VM's working directory. Select any definitions inside that workspace explicitly with
`ToolConfig.directory(...)`; copying a `workspace/tools` directory alone does not load it.
Files are copied, never mounted or synchronized back. Entries inside source directories must be
regular files and directories; symlinks inside those trees are rejected rather than following them
into unrelated application files.

Paths in definitions refer to the VM, not the application host. Pass credentials explicitly with
`env={"API_TOKEN": token}`. Environment substitutions in tool definitions are resolved inside the VM;
the application's environment and credentials are not inherited.

For Python providers or tool policy, select `ToolConfig.factory("module:factory")` on the
Runtime. The factory returns a `ToolRegistry`. Its module must be installed in the image or
supplied through `workspace`. For example, put this module in `job-source/backend_tools.py`:

```python
import platform

from marionette import PythonToolProvider
from marionette.tools import ToolRegistry


def system_name() -> str:
    """Identify the native tool execution environment."""
    return platform.system()


def make_tools() -> ToolRegistry:
    return ToolRegistry(
        [PythonToolProvider(namespace="machine", functions={"system_name": system_name})],
        (),
    )
```

Select it with:

```python
runtime = Runtime(tools=ToolConfig.factory("backend_tools:make_tools"))
executor = MicrosandboxPython(
    workspace="job-source",
    network="none",
)
async with runtime:
    async with runtime.session(executor=executor) as session:
        print(await session.tools.call("machine.system_name"))
```

Factories may be async. The module is imported when the session starts inside the VM, not in
the initiating process. Put tool middleware in the returned registry so it applies to both
scripts and direct SDK/MCP tool calls. `Runtime.middleware` continues to govern code execution
and the Runtime's storage/dependency operations.

`Runtime.from_base(".marionette")` also works here: it selects `.marionette/tools` and keeps
artifacts and workflows in file-backed storage. An explicit `tools=` selects a replacement
configuration rather than merging with that directory.

### Keep script permissions separate from VM networking

The `sandbox` argument uses the same `Sandbox` configuration as local Pyodide:

- `Sandbox.locked()` keeps script files in a private VFS and denies direct network and subprocess
  access. Explicit tools still have native VM access.
- `Sandbox(network="deps-only")` permits the existing package-host network allowlist for scripts
  and package installation. It does not grant general network access.
- `Sandbox.open()` permits direct script operations against the VM OS, not the application OS.
  Filesystem mode, network permission, and command permission can also be selected independently.

The separate `network` argument restricts the entire VM, including native tools. `"public"` permits
public-internet egress, not unrestricted access to the application host or private networks.
`"none"` disables external VM networking; VM-local file, subprocess, and loopback tools still work.
Thus `Sandbox(network="deny")` with a deliberately exposed HTTP tool is useful, while
`network="none"` prevents that tool from reaching an external service too.

### Bootstrap and packages

The default image provides CPython 3.13 for native tools. Custom images need CPython 3.13+ on `PATH`
and glibc Linux for the VM's native architecture. Agent scripts run in Pyodide, not that CPython
environment. Native image packages are available to tools but are not automatically importable
by scripts; scripts need Pyodide-compatible packages.

Marionette stages native host dependencies, a checksum-verified Linux Deno binary, and Pyodide
bootstrap assets before running the session. Bootstrap works with `network="none"`. The application
host must have the image and installation assets cached or be able to download them. Wheels use
uv's cache; reusable Deno assets live under the host Deno cache, configurable through `deno_dir`.
Every VM receives private copies, and VM changes never update these host caches.

To install script dependencies, use `network="public"` together with
`sandbox=Sandbox(network="deps-only")` or broader script network permission. `deps.sync()` installs
into Pyodide, not the native tool environment. Opening with `sync_deps=False` skips synchronization;
it does not make unavailable packages importable.

## Run Python in an owned Sprite

Install the Sprite SDK extra and provide an API token:

```bash
pip install 'marionette[sprites]'
export SPRITE_TOKEN='your-token'
```

`SpritePython()` reads `SPRITE_TOKEN` when the session opens. Sprite CLI login does not populate
that environment variable or otherwise configure SDK authentication. The token selects its
organization, so there is no separate organization setting.

```python
import asyncio

from marionette import Runtime, SpritePython


async def main() -> None:
    runtime = Runtime()
    async with runtime:
        async with runtime.session(executor=SpritePython()) as session:
            result = await session.run("print('running in a Sprite')\n6 * 7")
            result.raise_for_status()
            print(result.value)


asyncio.run(main())
```

Pass a token directly instead of using the environment, or inject an existing synchronous SDK
client:

```python
import sprites

by_token = SpritePython(token="your-token")
client = sprites.SpritesClient(token="your-token")
by_client = SpritePython(client=client)
```

Supplying both `token` and `client` is an error. Marionette borrows an injected client and never
closes it; the caller remains responsible for that client's lifetime. When Marionette creates the
client from a token, it owns and closes that client with the connection.

### Configure Sprite tools and script permissions

The Sprite contains Deno/Pyodide for agent scripts and a native tool host beside it.
The default `Sandbox.locked()` denies scripts direct native-file, network, and subprocess access.
Explicit tools retain the VM's native authority, including network access.

Use the same Runtime [tool configuration](#configure-tools-on-the-vm) as Microsandbox.
`SpritePython` supplies `sandbox`, `workspace`, and `env`; a tool factory creates providers
and tool middleware inside each Sprite.

Unlike Modal, the current Sprite API does not accept custom images. Fresh Sprites provide their
own installed software. Use trusted `setup_commands` to install additional native tools or packages
before the interpreter starts:

```python
from marionette import Runtime, Sandbox, SpritePython, ToolConfig

runtime = Runtime(tools=ToolConfig.factory("backend_tools:make_tools"))
executor = SpritePython(
    workspace="./job-source",
    sandbox=Sandbox(fs="real"),
    setup_commands=(("python", "-m", "pip", "install", "Pillow"),),
)
async with runtime:
    async with runtime.session(executor=executor) as session:
        print(await session.tools.call("machine.system_name"))
```

Each command is an argv sequence, not a shell string. Commands run in the copied workspace with
the native tool-host venv on `PATH`. `env` supplies explicit variables to setup commands and tools.
Setup commands and environment values are uploaded as configuration contents, not exec URL
arguments. Do not print credentials from your setup commands or tools.

Marionette does not copy executables or implicitly inherit credentials from your application
machine. Supplied workspace and tool-definition directories are copied, including hidden regular
files; symlinks and special files inside those directories are rejected. They are not synchronized
back.

Each fresh Sprite installs Marionette's native dependencies and checksum-pinned Deno/Pyodide
runtime. This setup requires VM network access and contributes to cold startup, independently of
script network permissions. No application-local Deno installation is needed.

Agent Python is Pyodide rather than native CPython. `deps.sync()` installs Pyodide-compatible
script packages and requires `Sandbox(network="deps-only")` or `"allow"` for downloads.
Native packages installed by setup commands remain for tools, not script imports.
See [thread and package limitations](runtime.md#thread-behavior-by-executor).

### Session ownership

The worker's binary records travel over the provider's stdin/stdout channels, with the framing and
memory behavior described above. Sprite's own connection-control messages remain part of the
provider protocol.

Constructing `SpritePython` is local and cheap; the remote Sprite is allocated only when the session
starts. Each session creates a uniquely named Sprite owned by that session. Closing the session or
its owning Runtime explicitly destroys the Sprite and its filesystem. Dropping the WebSocket alone
does not terminate the remote worker, so explicit lifecycle cleanup remains necessary. Interpreter
memory and guest-local files do not persist after close. Artifacts and workflows saved through the
host Runtime are separate and survive according to their storage configuration.
Creating and using the Sprite incurs the normal charges for the authenticated Sprite account.

Use async context managers or explicitly close sessions and runtimes. A killed host process or lost
account connectivity can prevent destruction. In that case, use the Sprite provider dashboard or
SDK to find Sprites with the `marionette-` name prefix and destroy only the affected Sprite.
Cleanup errors include its name. An open worker connection may keep its Sprite active between calls.

## Choose native or restricted local execution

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

Package downloads require separate network permission. For a Pyodide session that needs approved dependencies, use `Sandbox(network="deps-only")`; `Sandbox.locked()` does not allow package downloads. An unsuccessful installation is reported as a failure, not as an installed package.

Pyodide shares its runtime cache across sessions when `deno_dir` is supplied, while keeping
restricted guests from modifying it. Downloaded guest packages use a private per-session cache
removed when the session closes. Only reuse runtime caches you trust.

## Extending Marionette: custom executors and wire transport

An `Executor` supplies `startup_timeout`, `capabilities()`, and
`open(*, tools: ToolConfig | None = None)`. Declare its `tool_host` to identify how
Marionette should initialize tools:

- `"application"`: Marionette loads the configuration in its own process and forwards
  guest tool calls there, as with `LocalPython` and `Pyodide`.
- `"executor"`: Marionette passes the portable configuration to `open(tools=...)`.
  The executor provisions its native tool host and reports `"tool_host": "executor"`
  in the worker's ready response.
- `"remote"`: the endpoint is already configured by its operator, as with `RemotePython`.
  An initiating Runtime cannot supply a second tool configuration.

This declaration lets session construction reject local-only providers before opening
a backend connection. Applications still supply their configuration only to `Runtime`.

### Worker messages and large values

Internal worker messages use a MessagePack envelope containing only `type`, `id`, and a binary
`payload`. Executor transports and the satellite worker relay transfer packets unchanged, and
Deno reads only `type` and `id` for routing. Already-serialized data, including pickle, remains
opaque bytes and is never unpickled on the host.

`WorkerConnection.send(packet)` and `receive()` exchange complete, unframed `bytes`. Custom
connections own transport framing and delivery, and must close if a send is interrupted so an
incomplete frame cannot corrupt a later request.

Binary values transfer directly without base64 overhead. Each serialized message body must fit
in MessagePack's binary field (at most `2**32 - 1` bytes) and in memory at both endpoints.
Retaining large results or leaving output events unconsumed also retains their data.
Output events may contain partial lines or combine multiple writes.
