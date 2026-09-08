# Execution environments

[Documentation](README.md)

Marionette deliberately does not claim that every execution mode provides the same security boundary.

| Executor | Boundary and intended use |
| --- | --- |
| `LocalPython` | Native Python subprocess for trusted automation and development. Process isolation is not an adversarial sandbox. |
| `Pyodide` | Deno-hosted Python with the configured Deno file, network, and command restrictions. Use it when a local restricted environment is appropriate. |
| `MicrosandboxPython` | Native Python in a local, session-owned microVM, with optional guest networking. Use it for hardware-backed local isolation. |
| `RemotePython` | An executor that opens an authenticated worker channel to `SatelliteServer`; the initiating Runtime still owns tools, state, and policy. |
| `ModalPython` | Native Python in an owned, disposable Modal CPU container. Guest networking is allowed; tools, state, and policy stay in the initiating Runtime. |
| `SpritePython` | Native Python in an owned Sprite VM. Guest networking is allowed; tools, state, and policy stay in the initiating Runtime. |

A container around `SatelliteServer` can add deployment-level process and filesystem isolation. A deployment may choose gVisor or another container runtime, but Marionette does not ship a separate gVisor adapter. Choose `ModalPython` or `SpritePython` for a managed cloud sandbox rather than operating a satellite deployment yourself.

## Worker messages

Internal worker messages use a MessagePack envelope containing only `type`, `id`, and a binary
`payload`. The shared Python codec serializes request and response bodies into that payload.
Executor transports and the satellite worker relay transfer packets unchanged. Deno reads the
inbound envelope's routing fields, never the Python payload.

`WorkerConnection.send(packet)` and `receive()` exchange complete, unframed `bytes`, not Python
message dictionaries. Custom connections own transport framing and delivery, not value encoding.

Custom connections must close if a send is interrupted: a stream containing an incomplete frame
cannot safely carry the next request.

Already-serialized data, including pickle, remains opaque bytes. Guest code may serialize and
deserialize its own objects inside the interpreter; Marionette does not unpickle them on the host.

## Large values

Executors transfer binary values directly, without base64 overhead. Each serialized message body
must fit in MessagePack's binary field (at most `2**32 - 1` bytes) and in memory at both endpoints.
Retaining large results or leaving output events unconsumed also retains their data.
Output events may contain partial lines or combine multiple writes.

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

## Run Python in a local Microsandbox microVM

Install the optional SDK integration:

```bash
pip install 'marionette[microsandbox]'
```

Microsandbox must be able to start local microVMs. macOS requires Apple Silicon, and Linux requires
KVM access. Microsandbox's Windows support is a preview and this integration has not been tested on
Windows. Marionette uses the local backend only: if the process-wide Microsandbox SDK configuration
resolves to a cloud backend, opening a session fails before provisioning. No cloud account, cloud
runtime installation, or host filesystem mount is required.

```python
import asyncio

from marionette import MicrosandboxPython, Runtime


async def main() -> None:
    executor = MicrosandboxPython(
        image="python:3.13-slim",
        cpus=2,
        memory_mb=2048,
        network="none",
        startup_timeout=120,
    )
    async with Runtime() as runtime:
        async with runtime.session(executor=executor) as session:
            result = await session.run("6 * 7")
            result.raise_for_status()
            print(result.value)


asyncio.run(main())
```
The default image supplies CPython 3.13. Custom images must provide a compatible CPython 3.13+
interpreter on `PATH` and a glibc-based Linux userspace for the host's native VM architecture.


`cpus` is a positive virtual CPU count, `memory_mb` is a positive guest allocation in MiB, and
`network` is either `"public"` or `"none"`. These limits describe the guest. They do not bound host
memory: unread SDK output events are queued and can continue to consume host memory.
`"public"` permits public-internet egress rather than unrestricted access to the host or private
networks. With `"none"`, guest external networking is disabled, but host tool calls remain available.

Each session owns a new ephemeral microVM and guest disk. Closing the session or its Runtime destroys
both, so guest files and interpreter state do not persist across sessions. Artifacts, workflows, and
other state saved through the host Runtime use its configured storage and persist independently.
There are no host mounts into the guest.

Marionette stages its worker into the guest's private environment from architecture- and
Python-matched wheels on the host. This bootstrap does not depend on guest networking, including
with `network="none"`. The host must have the OCI image and worker packages cached or be able to
download them. Worker packages use uv's cache; Marionette does not maintain another persistent cache.

Normal dependency installation still downloads packages inside a public-network guest. With
`network="none"`, packages must already be available. Packages inherited from the image are importable,
but uv does not count them as installed in the private virtual environment when synchronizing
dependencies. For image-managed dependencies, open the session with `sync_deps=False`, for example
`runtime.session(executor=MicrosandboxPython(network="none"), sync_deps=False)`.
Packages already installed in the private environment can be synchronized offline normally.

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

The synchronous SDK handles finite provisioning, worker upload, and destruction operations off the
host event loop. The long-lived authenticated worker stream uses the standard `websockets` library.
The remote process runs the same portable `guest.py`, `wire.py`, and `local_worker.py` bridge used by
other native executors, with the usual `Runtime` and `Session` machinery on the host.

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

`SpritePython` allows direct network access from guest code, as does `ModalPython`. Host tools remain
mediated by the initiating Runtime, but direct guest networking does not pass through that middleware.
Use the executor when an ephemeral remote VM with native Python and network access is the intended
boundary, not when guest network isolation or persistence across sessions is required.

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

Pyodide shares its runtime cache across sessions when `deno_dir` is supplied, but restricted guests
cannot modify it. Downloaded guest packages use a private cache removed when the session closes.
Only reuse runtime caches you trust; discard caches exposed to untrusted code by older versions.
