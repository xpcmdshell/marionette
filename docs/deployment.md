# Hosted runtimes

[Documentation](README.md)

`SatelliteServer` supports two related but distinct deployment models:

1. **Remote worker execution.** Keep an initiating `Runtime` in the application and pass `RemotePython(server.url, token=...)` to `runtime.session()`. Artifacts, workflows, dependency configuration, and their policy stay in that Runtime. The satellite operator configures any native tools inside a Microsandbox, Modal, or Sprite worker. Use `session.tools` to discover and call them.
2. **A hosted Runtime.** Use `RuntimeClient.connect(server.url, token=...)` when the server owns the tools, storage, policy, and sessions. The client has the same session, run, scoped-stream, cancel, `session.tools`, and `as_tool` contract, but it does not accept local providers or storage.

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
            available_tools = await session.tools.list()
            result.raise_for_status()
    await server.close()
```

`RemotePython` uses the authenticated `/worker` WebSocket channel. Hosted Runtime operations and client sessions use the server's authenticated HTTP/WebSocket API; `/health` is the public health probe. The server generates session IDs and never maps an untrusted ID directly to a filesystem path.

Each hosted session uses one persistent WebSocket at `/sessions` for startup and execution.
Configure proxies to support WebSocket upgrades and keep the connection open between runs.
If the connection drops, the server reclaims the interpreter, including during startup.
Open a new session and reload any saved artifacts you need. The client does not
replay interrupted code.

Upgrade `RuntimeClient` and the satellite together. The hosted session protocol uses chunked
binary messages and is incompatible with the previous HTTP session creation and per-run streams.

### Configure tools for remote workers

With `RemotePython`, tool configuration belongs to the satellite operator. For example, the
server can load definitions from `/var/lib/marionette/tools` inside each microVM:

```python
from marionette import MicrosandboxPython, Runtime, SatelliteServer

server_runtime = Runtime.from_base("/var/lib/marionette")
server = SatelliteServer(
    server_runtime,
    executor_factory=lambda: MicrosandboxPython(
        image="python:3.13-slim",
        network="none",
    ),
    auth_token="change-me",
)
```

The operator can instead pass `tools=ToolConfig.factory("backend_tools:make_tools")` to that
Runtime, with the factory module installed in the image or supplied through the executor's
workspace. Tool providers and middleware are created inside each backend session.

The initiating application opens its own Runtime without tool configuration:

```python
from marionette import FileStorage, RemotePython, Runtime

async with Runtime(storage=FileStorage("./client-state")) as runtime:
    async with runtime.session(
        executor=RemotePython("https://worker.example.com", token="change-me")
    ) as session:
        available_tools = await session.tools.list()
        result = await session.run("6 * 7")
        result.raise_for_status()
```

`RemotePython` transports worker messages; it does not deploy the initiating application's
providers, directories, or factories. Configure storage directly, as above, when retaining
client-side state without `from_base`'s automatic tool-directory selection.

Raw `LocalPython` and local `Pyodide` workers require a satellite Runtime without tool
configuration. To use tools hosted in the satellite's application process, connect with
`RuntimeClient` instead. Those tools are exposed through an open client session's `session.tools`;
remote tool calls always require a session.

## Run the satellite service

Start the service with Redis storage:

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

To capture server-side worker startup or relay failures, configure Python logging on the
`marionette` logger (silent by default via `NullHandler`). See [logging](runtime.md#logging).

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
`/health` reports static server metadata with tool scope `"session"` without opening a session.
Use `check_runtime_health` when you want an active probe session that also lists tools.
The SDK backend must resolve to local; cloud selection is rejected before provisioning.
The [MCP configuration options](mcp.md) for script permissions, source, factories, and explicit
environment variables also apply here. See [execution environments](execution.md) for prerequisites,
offline bootstrap, and native-tool versus Pyodide package support.

## Generate a container invocation plan

Print a Docker or Podman invocation command as JSON without starting a container:

```bash
marionette-satellite plan \
  --image ghcr.io/example/marionette-runtime:latest \
  --runtime docker \
  --host-port 8080 \
  --container-port 8080 \
  --auth-token "$MARIONETTE_AUTH_TOKEN"
```

See [`../examples/hosted_deployment/`](../examples/hosted_deployment/) for a complete Dockerfile and Docker Compose stack with Redis. Supported environment variables are `MARIONETTE_REDIS_URL`, `MARIONETTE_REDIS_PREFIX`, `MARIONETTE_WORKSPACE_ID`, and `MARIONETTE_AUTH_TOKEN`.
