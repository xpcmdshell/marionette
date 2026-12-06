<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/hero-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="docs/assets/hero-light.svg">
    <img alt="Marionette: Python code mode for agents" src="docs/assets/hero-light.svg" width="100%">
  </picture>
</p>

<p align="center">
  <a href="https://github.com/xpcmdshell/marionette/actions/workflows/ci.yml"><img alt="CI" src="https://github.com/xpcmdshell/marionette/actions/workflows/ci.yml/badge.svg"></a>
  <img alt="Python 3.13+" src="https://img.shields.io/badge/python-3.13%2B-2B5B84">
  <img alt="MCP &amp; Python SDK" src="https://img.shields.io/badge/interface-MCP%20%26%20Python%20SDK-2B5B84">
  <a href="LICENSE"><img alt="License: MIT" src="https://img.shields.io/badge/license-MIT-59636E"></a>
</p>

<p align="center">
  <a href="docs/README.md">Documentation</a> |
  <a href="#quickstart">Quickstart</a> |
  <a href="#connect-a-coding-agent-mcp">MCP Setup</a> |
  <a href="#use-the-python-sdk">Python SDK</a> |
  <a href="examples/">Examples</a>
</p>

---

Marionette gives AI agents a persistent Python interpreter with top-level `await` and four built-in namespaces (`tools.*`, `artifacts.*`, `workflows.*`, `deps.*`). Instead of bouncing every intermediate tool result back through the model's context window, the agent writes Python to loop, filter, combine calls, persist outputs, and return a compact summary.

Use it with any MCP-compatible coding agent or embed it directly in your own agent via the Python SDK.

*Marionette is the successor to [py-code-mode](https://github.com/xpcmdshell/py-code-mode).*

## Why code mode

Calling one tool per model turn multiplies round trips and copies every intermediate payload into the context window, raising both latency and token usage. In Marionette, the model writes one async Python block that calls tools, loops and collates outputs in a persistent interpreter, saves full results as artifacts, and returns only the final summary.

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/code-mode-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="docs/assets/code-mode-light.svg">
    <img alt="Shape comparison: multi-turn tool-call loop versus single-turn Marionette code mode" src="docs/assets/code-mode-light.svg" width="100%">
  </picture>
</p>

For example, with CI and issue-tracker tools configured (illustrative), an agent investigating failed builds writes one script:

```python
jobs = await tools.ci.failed_jobs(project="checkout")
report = []
for job in jobs:
    logs = await tools.ci.logs(job_id=job["id"])
    issues = await tools.issues.search(query=job["name"])
    report.append({"job": job["name"], "logs": logs, "issues": issues})

await artifacts.save("ci/investigation.json", report)
{"failed_jobs": len(report), "report": "ci/investigation.json"}
```

Full logs and intermediate payloads stay in interpreter memory or durable artifacts; only the final summary returns to the model.

---

## Quickstart

Requires Python 3.13+ and [uv](https://docs.astral.sh/uv/getting-started/installation/). Run the local quickstart from a clone:

```bash
git clone https://github.com/xpcmdshell/marionette.git
cd marionette
uv run python examples/quickstart.py --workspace .marionette
```

It runs an unsandboxed local Python session that calls a declarative CLI tool, creates and invokes a workflow, and saves an artifact:

```json
{
  "artifact": {
    "slug": "hello-docs",
    "workflow": "quickstart:hello-docs"
  },
  "deps": ["packaging"],
  "slug": "hello-docs",
  "workflow": "quickstart:hello-docs"
}
```

See the [Python getting-started guide](docs/getting-started.md) for installation extras and full SDK walkthroughs.

---

## Connect a coding agent (MCP)

Launch Marionette's stdio MCP server directly with `uvx` (no clone required):

```bash
uvx --from git+https://github.com/xpcmdshell/marionette.git \
  marionette-mcp --executor local --base /absolute/path/to/workspace
```

The agent receives `run_code`, `reset_session`, tool/artifact/workflow/dependency MCP tools, and a discoverable `marionette://docs/getting-started` resource. Streamable HTTP transport and `--executor pyodide` / `--executor microsandbox` are also supported.

See [MCP setup and flags](docs/mcp.md).

## Use the Python SDK

Open a `Runtime` for durable state and tool configuration, then open an `AgentSession` on your chosen executor for serialized execution, explicit reset after timeouts, and ready-to-use agent instructions:

```python
import asyncio
from marionette import LocalPython, Runtime, ToolConfig, tool


@tool("ops")
async def current_status(service: str) -> dict:
    """Return current health for a service."""
    return {"service": service, "state": "healthy"}


async def main() -> None:
    async with Runtime(tools=ToolConfig.local([current_status])) as runtime:
        async with runtime.agent_session(executor=LocalPython()) as agent:
            python_tool, reset_tool = agent.as_tools()
            system_prompt_appendix = agent.instructions  # pass to your LLM
            result = await python_tool(code='await tools.ops.current_status(service="api")')
            print(result["value"])  # {'service': 'api', 'state': 'healthy'}


asyncio.run(main())
```

See the [Python SDK guide](docs/getting-started.md) and the [Copilot SDK example](examples/copilot_sdk_agent/).

---

## Core capabilities

### Configure tools once (`ToolConfig`)

Expose Python functions, CLI commands, HTTP endpoints, or external MCP servers as async `tools.*` bindings. Choose the source matching where your sessions run:

- **`ToolConfig.local(providers, middleware=...)`** for inline Python callables on local executors.
- **`ToolConfig.directory("./tools")`** for declarative YAML/JSON tool definitions (portable across local, VM, and cloud executors).
- **`ToolConfig.factory("module:make_tools")`** for a Python factory returning a `ToolRegistry` inside the execution host.

See [Tool configuration](docs/capabilities.md#configure-tools) and the [Declarative tool schema](docs/tool-definitions.md).

### Persist results as artifacts

Interpreter globals live for one session. Save structured data, text, or files to durable storage (local files or Redis) and search metadata with glob patterns without loading full contents into context:

```python
await artifacts.save("reports/investigation.json", report)
await artifacts.search(pattern="reports/**/*.json")
```

### Turn working scripts into versioned workflows

Save repeatable multi-step operations as named, parameterized workflows that any later session can search and invoke:

```python
await workflows.create(
    name="check_release",
    source="""async def run(service: str):
    release = await tools.deployments.latest(service=service)
    errors = await tools.monitoring.error_groups(
        service=service, since=release["deployed_at"],
    )
    report = {"release": release, "errors": errors}
    await artifacts.save(f"releases/{service}.json", report)
    return report
""",
)
await workflows.invoke("check_release", service="checkout")
```

See [Artifacts, workflows, storage, and policy](docs/capabilities.md).

---

## Architecture and execution environments

Your application's `Runtime` owns durable storage (`artifacts`, `workflows`, `deps`) and policy middleware. On isolated VM and cloud executors (`MicrosandboxPython`, `ModalPython`, `SpritePython`), each session runs agent scripts in Pyodide and executes explicit tools natively inside that same sandbox, while state calls return to your host `Runtime` so committed outputs survive when a session ends. On local executors (`LocalPython`, `Pyodide`), tools run in your host process instead.

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/architecture-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="docs/assets/architecture-light.svg">
    <img alt="Marionette architecture: Host Runtime owns durable Storage while each isolated Session runs Pyodide scripts alongside a native Tool Host" src="docs/assets/architecture-light.svg" width="100%">
  </picture>
</p>

| Executor | Where scripts run | Where tools run | Best for |
| --- | --- | --- | --- |
| `LocalPython` | Native Python subprocess | Application process | Trusted local automation and development |
| `Pyodide` | Local Deno/Pyodide sandbox | Application process | Local script restrictions without VM overhead |
| `MicrosandboxPython` | Deno/Pyodide in a fresh local microVM | Native `tool_host` inside the microVM | Strong local per-session isolation (Apple Silicon / Linux KVM) |
| `ModalPython` | Deno/Pyodide in an owned Modal container | Native `tool_host` inside the container | Managed cloud sandboxes with custom images |
| `SpritePython` | Deno/Pyodide in an owned Sprite VM | Native `tool_host` inside the Sprite | Ephemeral cloud VMs with explicit setup commands |
| `RemotePython` / `RuntimeClient` | Hosted `SatelliteServer` worker | Satellite operator's configured backend | Shared multi-session or containerized deployments |

See [Execution environments](docs/execution.md), [Modal sandboxes](docs/modal.md), and [Hosted runtimes](docs/deployment.md).

---

## Documentation

| Guide | Covers |
| --- | --- |
| [Getting started](docs/getting-started.md) | Installation extras, `Runtime`, `Session`, inline tools, artifacts, `as_tool()` |
| [MCP setup](docs/mcp.md) | Coding-agent stdio/HTTP setup, timeouts, runtime dependency opt-in, session resets |
| [Capabilities & storage](docs/capabilities.md) | `ToolConfig`, artifacts, workflows, dependencies, Redis, policy middleware, `marionette-store` |
| [Declarative tool definitions](docs/tool-definitions.md) | YAML/JSON schemas for CLI, HTTP, and MCP tools plus `marionette-tools` |
| [Runtime lifecycle](docs/runtime.md) | Streaming, `RunError`, cancellation, concurrency, Pyodide thread behavior, logging |
| [Execution environments](docs/execution.md) | `LocalPython`, `Pyodide`, `MicrosandboxPython`, `SpritePython`, `Sandbox(fs=...)`, custom executors |
| [Modal sandboxes](docs/modal.md) | Modal setup, custom images, secrets, and lifecycle cleanup |
| [Hosted runtimes](docs/deployment.md) | `SatelliteServer`, `RuntimeClient`, `RemotePython`, and container deployment |
| [Examples](examples/) | Runnable quickstart, policy/audit, Copilot SDK agent, and Docker Compose + Redis |
