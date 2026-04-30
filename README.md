# Marionette

Marionette gives agents a persistent Python code mode.

Agents write normal async Python. They can call approved tools, save artifacts, compose reusable workflows, and inspect or manage dependencies. Application developers stay in control of which capabilities exist, how state is stored, which executor runs code, and what policy boundaries are enforced.

The core idea is simple: instead of giving an agent a pile of one-shot tools, give it a durable Python workspace where tools, files, workflows, packages, and execution policy are all explicit.

## What Is It?

Marionette is a runtime for agent-written Python.

Inside a Marionette session, an agent can:

- call configured CLI, HTTP, MCP, or Python tools through generated bindings
- save durable outputs and intermediate data as artifacts
- create reusable workflows and call them later
- search existing workflows before solving a task from scratch
- use approved Python dependencies
- run locally, in a local sandbox, or against a remote/container satellite

A typical loop looks like this:

1. The agent searches for an existing workflow.
2. If none fits, it writes Python to solve the task.
3. It calls approved tools through `tools.*`.
4. It saves useful outputs through `artifacts.*`.
5. If the solution is reusable, it saves it as a workflow.
6. Future agents can find and call that workflow directly.

This lets agents accumulate reusable operational knowledge instead of starting every task from zero.

## The Runtime Namespaces

Agent-written code works through four main namespaces:

| Namespace | Purpose |
| --- | --- |
| `tools.*` | Generated async bindings for configured CLI, HTTP, MCP, and Python tools. |
| `workflows.*` | Search, call, create, version, export, and import reusable Python workflows. |
| `artifacts.*` | Save, load, list, search, export, and import durable state. |
| `deps.*` | Inspect and optionally manage runtime Python dependencies. |

These namespaces are mediated by the host runtime. Developers can add middleware for policy, audit logging, guardrails, request rewriting, approvals, and observability before a tool or storage operation is allowed to happen.

## What Does Agent Code Look Like?

Here is the kind of Python an agent writes inside Marionette:

```python
services = await artifacts.load("service-watchlist.json")

for service in services:
    status = await tools.github.get_service_status(service=service)
    incidents = await tools.incidents.recent(service=service, limit=5)

    packet = {
        "service": service,
        "status": status,
        "recent_incidents": incidents,
        "needs_attention": status["state"] != "healthy" or bool(incidents),
    }

    await artifacts.save(f"handoffs/{service}.json", packet)

    if packet["needs_attention"]:
        await tools.slack.post_message(
            channel="#oncall",
            text=f"{service} needs attention: {status['state']}",
        )

packet
```

The agent gets normal Python control flow, approved packages, persistent state, and direct generated bindings like `tools.slack.post_message(...)`. The application decides what `tools.slack` means, where artifacts are stored, and whether this code is allowed to touch the host filesystem, network, or shell.

## Workflow Composition

When a task becomes reusable, the agent or developer can save it as a workflow:

```python
# workflows/prepare_oncall_handoff.py

async def run(service: str) -> dict:
    status = await tools.github.get_service_status(service=service)
    incidents = await tools.incidents.recent(service=service, limit=5)
    runbook = await tools.docs.lookup_runbook(service=service)

    return {
        "service": service,
        "owner": await tools.pagerduty.primary_oncall(service=service),
        "status": status,
        "recent_incidents": incidents,
        "runbook": runbook,
        "needs_attention": status["state"] != "healthy" or bool(incidents),
    }
```

Later, an agent can call:

```python
packet = await workflows.prepare_oncall_handoff(service="payments")
```

The workflow can be stored on disk, in Redis-backed storage, or promoted between environments with the storage operator CLI.

## How Do I Try It?

There are two common starting paths:

| If you want to... | Start with... |
| --- | --- |
| Embed Marionette in your own Python app or agent framework | the Python SDK |
| Give an MCP-capable client a code-mode runtime | the MCP server |

For a local checkout, run the quickstart:

```bash
uv run python examples/quickstart.py --workspace .marionette
```

That creates a local Marionette workspace with example tools, workflows, artifacts, and dependency state.

## Python SDK

Use the SDK when your application owns the agent loop and wants direct control over runtime configuration.

```python
from marionette import CodeRuntime

runtime = CodeRuntime.from_base(".marionette", venv="managed")

async with runtime:
    result = await runtime.run("""
message = "Hello from Marionette"
slug = await tools.text.slugify(text=message)

await artifacts.save("hello.json", {
    "message": message,
    "slug": slug,
})

{"slug": slug}
""")

print(result.value)
```

`CodeRuntime.from_base(...)` uses a one-directory workspace layout:

```text
.marionette/
  tools/
  workflows/
  artifacts/
  requirements.txt
```

That is the convenience path for local development. More explicit constructors are available when you want to configure storage, executors, middleware, dependency policy, or remote execution directly.

## MCP Server

Use the MCP server when you want to expose Marionette to an MCP-capable client.

```bash
marionette-mcp --base ~/.marionette
```

The MCP server exposes code execution, tool discovery, workflow operations, artifact operations, and dependency operations through an MCP-compatible surface. The same runtime namespaces are available inside executed Python code.

For HTTP transport with bearer auth:

```bash
MARIONETTE_MCP_AUTH_TOKEN=change-me \
  marionette-mcp --base ~/.marionette \
  --transport http \
  --host 127.0.0.1 \
  --port 8765
```

## Configuring Tools

Tools are configured by the developer and exposed to agents as generated async Python bindings.

Workspace tool definitions live under:

```text
.marionette/tools/
```

Supported declarative providers include CLI commands, HTTP endpoints, and MCP servers.

Validate tool definitions before exposing them to an agent:

```bash
marionette-tools validate .marionette/tools
marionette-tools inspect .marionette/tools
```

### CLI Tools

```yaml
name: grep
type: cli
description: Local text search
command: rg
schema:
  options:
    ignore_case: {type: boolean, short: i}
    glob: {type: array, flag: --glob}
    context: {type: integer, short: C}
  positional:
    - name: pattern
      required: true
    - name: path
      default: "."
recipes:
  search:
    description: Search text in a path
    params:
      pattern: {}
      path: {default: "."}
      ignore_case: {default: false}
      glob: {required: false}
      context: {default: 0}
```

Agent code:

```python
matches = await tools.grep.search(
    pattern="CodeRuntime",
    path="src",
    glob=["*.py"],
)
```

Marionette builds argv directly. It does not invoke CLI tools through a shell.

### HTTP Tools

```yaml
name: github
type: http
description: GitHub REST API
base_url: https://api.github.com
auth:
  type: bearer
  env: GITHUB_TOKEN
headers:
  Accept: application/vnd.github+json
endpoints:
  list_issues:
    method: GET
    path: /repos/{owner}/{repo}/issues
    params:
      owner: {in: path, required: true}
      repo: {in: path, required: true}
      state: {in: query, default: open}
```

Agent code:

```python
issues = await tools.github.list_issues(
    owner="xpcmdshell",
    repo="marionette",
    state="open",
)
```

### MCP Tools

MCP tools can be exposed from stdio, SSE, or streamable HTTP servers.

```yaml
name: exa
type: mcp
transport: stdio
command: npx
args: ["-y", "exa-mcp-server"]
env:
  EXA_API_KEY: ${EXA_API_KEY}
```

Agent code uses the generated namespace:

```python
results = await tools.exa.search(query="recent Marionette issues")
```

Remote MCP servers can be configured with a URL instead:

```yaml
name: search
type: mcp
transport: streamable_http
url: https://example.com/mcp
headers:
  Authorization: Bearer ${SEARCH_TOKEN}
```

Environment placeholders are resolved when the provider is loaded. Missing required environment variables fail loudly before an agent receives the tool.

## Execution Backends and Sandboxing

Marionette separates the agent-facing Python interface from the executor that actually runs code.

| Backend | Use it for |
| --- | --- |
| Local subprocess | Trusted local automation, fast development, managed virtual environments. |
| Deno/Pyodide | Local sandboxing with explicit file, network, and command restrictions. |
| Remote satellite | Networked execution against an authenticated runtime. |
| Container satellite | Stronger process/filesystem isolation through container deployment. |

Local subprocess execution is convenient process isolation, not a hard adversarial sandbox.

For local sandboxing, use the Deno/Pyodide path:

```python
from marionette import CodeRuntime, Sandbox

runtime = CodeRuntime.sandboxed(
    ".marionette-sandbox",
    sandbox=Sandbox.locked(),
)
```

For remote execution:

```python
from marionette import CodeRuntime

runtime = CodeRuntime.remote(
    "https://satellite.example.com",
    auth_token="change-me",
)
```

## Storage and Promotion

Marionette state can be stored behind different backends.

The file backend is useful for local development and reviewable workspaces. Redis-backed storage is useful for shared or deployed runtimes.

The storage operator can inspect, diff, bootstrap, pull, and promote workspace state:

```bash
marionette-store list file://.marionette
marionette-store diff file://.marionette redis://localhost:6379/0
marionette-store pull redis://localhost:6379/0 file://review-copy
```

Workflows, artifacts, dependency state, and declarative tool definitions can be moved through the same promotion surface.

## Production Policy and Audit

Tool calls and host-mediated runtime actions can pass through middleware.

Use this for:

- approval checks
- guardrails
- audit logging
- request redaction
- observability
- tool-call injection or rewriting
- denying risky operations before execution

Policy denials are surfaced as structured execution errors and stream events, so applications can show the agent or operator exactly what was blocked and why.

## Satellite and Container Deployment

`marionette-satellite` runs an authenticated remote execution service.

```bash
MARIONETTE_AUTH_TOKEN=change-me \
  marionette-satellite serve \
  --host 0.0.0.0 \
  --port 7777 \
  --workspace-root /var/lib/marionette
```

A client can connect with:

```python
runtime = CodeRuntime.remote(
    "http://localhost:7777",
    auth_token="change-me",
)
```

For container deployments, Marionette can produce explicit Docker or Podman run plans without shell interpolation:

```bash
marionette-satellite plan \
  --image ghcr.io/example/marionette-satellite:latest \
  --workspace-root /data/marionette
```

See `examples/hosted_deployment/` for a Redis-backed satellite deployment shape.

## Examples

- `examples/quickstart.py` - local workspace with tools, workflows, artifacts, and dependencies
- `examples/production_policy.py` - policy middleware and audit evidence
- `examples/copilot_sdk_agent/` - exposing Marionette as a tool to an agent framework
- `examples/hosted_deployment/` - container satellite with Redis-backed state

## Capability Boundaries

Marionette is explicit about what is enforced where.

- Generated tool bindings are mediated by the host runtime.
- CLI tools are executed without shell interpolation.
- Environment-backed secrets are resolved before tool exposure.
- Local subprocess execution is for trusted automation.
- Deno/Pyodide is the local sandbox path.
- Remote/container satellites provide stronger deployment isolation.
- Storage backends determine where artifacts, workflows, dependencies, and vector caches persist.

The goal is not to pretend every mode has the same security boundary. The goal is to make the boundary explicit, inspectable, and configurable.
