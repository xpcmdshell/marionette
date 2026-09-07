# Execution environments

[Documentation](README.md)

Marionette deliberately does not claim that every execution mode provides the same security boundary.

| Executor | Boundary and intended use |
| --- | --- |
| `LocalPython` | Native Python subprocess for trusted automation and development. Process isolation is not an adversarial sandbox. |
| `Pyodide` | Deno-hosted Python with the configured Deno file, network, and command restrictions. Use it when a local restricted environment is appropriate. |
| `RemotePython` | An executor that opens an authenticated worker channel to `SatelliteServer`; the initiating Runtime still owns tools, state, and policy. |
| `ModalPython` | Native Python in an owned Modal CPU sandbox, with guest networking blocked by default. Tools, state, and policy stay in the initiating Runtime. |

A container around `SatelliteServer` can add deployment-level process and filesystem isolation. A deployment may choose gVisor or another container runtime, but Marionette does not ship a separate gVisor adapter. Choose `ModalPython` for a managed cloud sandbox rather than operating a satellite deployment yourself.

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
