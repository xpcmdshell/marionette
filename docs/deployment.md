# Hosted runtimes

[Documentation](README.md)

`SatelliteServer` supports two related but distinct deployment models:

1. **Remote worker execution.** Keep an initiating `Runtime` in the application and pass `RemotePython(server.url, token=...)` to `runtime.session()`. State stays in that initiating Runtime. Native worker executors also use its tools; a Microsandbox worker instead owns its tools inside the job's VM. Use `session.tools` for either arrangement.
2. **A hosted Runtime.** Use `RuntimeClient.connect(server.url, token=...)` when the server owns the tools, storage, policy, and sessions. The client has the same session, run, scoped-stream, cancel, and `as_tool` contract, but it does not accept local providers or storage.

## Configure a server explicitly

A server is explicit about both its host Runtime and worker factory:

```python
from marionette import LocalPython, Runtime, RuntimeClient, SatelliteServer

server_runtime = Runtime.from_base("/var/lib/marionette")
server = SatelliteServer(
    server_runtime,
    executor_factory=lambda: LocalPython(),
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

`RemotePython` uses the authenticated `/worker` WebSocket channel. Hosted Runtime operations and client sessions use the server's authenticated HTTP/WebSocket API; `/health` is the public health probe. The server generates session IDs and never maps an untrusted ID directly to a filesystem path.

## Run the satellite service

The CLI preserves a useful container deployment shape:

```bash
MARIONETTE_AUTH_TOKEN=change-me \
  marionette-satellite serve \
  --host 0.0.0.0 \
  --port 8080 \
  --executor local \
  --redis-url redis://redis:6379/0 \
  --redis-prefix marionette \
  --workspace-id hosted-demo
```

`--executor local`, `--executor pyodide`, or `--executor microsandbox` is required, with the same
flag-compatibility rules as `marionette-mcp`; `/health` reports the selected executor.

To isolate satellite sessions and their tools in local microVMs, install the optional extra and
Deno 2.9.6 on the satellite host, then select Microsandbox:

```bash
pip install 'marionette[microsandbox]'
MARIONETTE_AUTH_TOKEN=change-me \
  marionette-satellite serve \
  --host 0.0.0.0 \
  --port 8080 \
  --executor microsandbox \
  --microsandbox-image python:3.13-slim \
  --microsandbox-cpus 2 \
  --microsandbox-memory-mb 2048 \
  --microsandbox-network none \
  --storage-root /var/lib/marionette
```

The executor factory equivalent is
`lambda: MicrosandboxPython(image="python:3.13-slim", cpus=2, memory_mb=2048, network="none")`.
Each client session gets its own Deno/Pyodide interpreter, native tools, ephemeral VM, and disk.
The CLI copies tool definitions into that VM; artifacts and workflow definitions remain in the
satellite's configured storage. Discover and call backend tools through `RemoteSession.tools`.
For this mode `/health` reports tool scope as `session`, since no shared tool process is started.
The SDK backend must resolve to local; cloud selection is rejected before provisioning.
The [MCP configuration options](mcp.md) for script permissions, source, factories, and explicit
environment variables also apply here. See [execution environments](execution.md) for prerequisites,
offline bootstrap, and native-tool versus Pyodide package support.

## Generate a container invocation plan

For an explicit Docker or Podman invocation plan rather than starting the service:

```bash
marionette-satellite plan \
  --image ghcr.io/example/marionette-runtime:latest \
  --runtime docker \
  --host-port 8080 \
  --container-port 8080 \
  --auth-token "$MARIONETTE_AUTH_TOKEN"
```

The plan is configuration output; it does not start a container or provide a new execution adapter.

See [`../examples/hosted_deployment/`](../examples/hosted_deployment/) for Docker Compose plus Redis. The environment variables `MARIONETTE_REDIS_URL`, `MARIONETTE_REDIS_PREFIX`, `MARIONETTE_WORKSPACE_ID`, and `MARIONETTE_AUTH_TOKEN` are retained for deployment configuration.
