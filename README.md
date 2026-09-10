# Marionette

**Python code mode for agents.**

Marionette gives agents Python code mode: write Python to orchestrate tools,
explore results in a persistent interpreter, and save workflows that encode
repeatable processes.

Use it with your coding agent over MCP or integrate it with your custom agent
through the Python SDK.

[Documentation](docs/README.md) · [Try it](#try-it) · [Connect your agent](#connect-your-agent) · [Examples](examples/)

## Tools become code

An agent can combine tool calls, loops, and data processing in one execution,
then return a useful result instead of passing every intermediate step back to
the model.

For example, an agent investigating a failed build could collect logs and related
issues across your CI and issue tracker. With those tools configured, the code
might look like this:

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

The CI and issue-tracker tools here are illustrative. Marionette exposes your
Python functions, CLI commands, HTTP endpoints, and MCP tools as async bindings.
The agent can keep the full investigation in an artifact and return just the
summary it needs.

## Try it

The quickstart uses the unsandboxed Python subprocess backend.
With [uv](https://docs.astral.sh/uv/getting-started/installation/) installed:

```bash
git clone https://github.com/xpcmdshell/marionette.git
cd marionette
uv run python examples/quickstart.py --workspace .marionette
```

It calls a tool, creates and invokes a workflow, and saves an artifact. The result
includes:

```json
{
  "slug": "hello-docs",
  "workflow": "quickstart:hello-docs",
  "artifact": {
    "slug": "hello-docs",
    "workflow": "quickstart:hello-docs"
  },
  "deps": ["packaging"]
}
```

The workspace is yours to keep. See the [Python getting-started guide](docs/getting-started.md)
for a walkthrough of the runtime and session APIs.

## Connect your agent

Configure your coding agent to launch this MCP server over stdio:

```bash
uv run --directory /absolute/path/to/marionette marionette-mcp \
  --executor local \
  --base /absolute/path/to/workspace
```

The agent gets `run_code`, a persistent Python interpreter with top-level `await`,
and a discoverable guide to the available namespaces.

[Agent setup and MCP configuration →](docs/mcp.md)

## Keep results, not just interpreter state

The interpreter is persistent, much like IPython. Artifacts keep results across
sessions and give agents a place to store data, reports, and generated files.

```python
await artifacts.save("reports/investigation.json", report)
await artifacts.search(pattern="reports/**/*.json")
```

Artifacts can hold structured data, text, or file bytes. Search returns metadata,
so the agent can choose what to load rather than pull every saved result into
context.

[Artifacts, tools, and storage →](docs/capabilities.md)

## Turn a working process into a workflow

Save a multi-step operation once, then invoke it with new inputs. For example,
a deployment check could combine release information and monitoring data using
your own tool bindings:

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

Workflows are discoverable and versioned, and can call other workflows. The agent
can find and reuse a process instead of reconstructing it from conversation history.

[Workflow and namespace reference →](docs/capabilities.md)

## Bring your own agent framework

The Python SDK exposes an open session as a callable tool. Your application owns
its lifetime; the adapter uses the same persistent interpreter.

```python
import asyncio
from marionette import LocalPython, Runtime

async def main():
    async with Runtime() as runtime:
        async with runtime.session(executor=LocalPython()) as session:
            python_tool = session.as_tool()
            await python_tool(code="values = [10, 20, 30]")
            result = await python_tool(code="sum(values)")
            print(result["value"])  # 60

asyncio.run(main())
```

[SDK guide](docs/getting-started.md) · [Copilot SDK example](examples/copilot_sdk_agent/)

## Choose where code runs

Choose the backend that fits your setup: an unsandboxed Python subprocess,
Deno/Pyodide for restricted local execution, Microsandbox for a fresh local microVM
containing each job's scripts and native tools, or managed cloud and satellite executors.

Tool composition, artifacts, and workflows use the same APIs across backends.
The execution guides explain where tools run, package support, and each backend's isolation model.

[Execution environments](docs/execution.md) · [Modal](docs/modal.md) · [Hosted runtimes](docs/deployment.md)

## Learn more

- [Getting started](docs/getting-started.md) — build an application with the Python SDK.
- [Coding-agent setup](docs/mcp.md) — MCP connections, dependency permissions, and session controls.
- [Runtime lifecycle](docs/runtime.md) — streaming, results, errors, and concurrency.
- [Capabilities and storage](docs/capabilities.md) — tools, workflows, artifacts, dependencies, and policy.
- [Examples](examples/) — runnable SDK, agent integration, policy, and deployment examples.
