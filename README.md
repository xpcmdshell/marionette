# Marionette

Marionette is a Python code-mode runtime for agents. Agent-written Python runs in a persistent interpreter with developer-configured capabilities such as generated tool bindings, workflows, artifacts, dependencies, and middleware; how strongly raw file, network, and command access is isolated depends on the selected executor.

The public API is intentionally small for the common path and explicit for production. Use `CodeRuntime.from_base(...)` for a one-directory local workspace, `marionette-mcp --base ...` for MCP-capable clients, `marionette-satellite serve ...` for authenticated remote execution, and `marionette-store ...` for reviewing or promoting persisted state.

## Local quickstart

The shortest path is a workspace directory with optional `tools/`, `workflows/`, `artifacts/`, and `requirements.txt` entries. This executable example seeds a CLI tool and workflow, runs code through generated bindings, writes an artifact, and prints the persisted result:

```bash
python examples/quickstart.py --workspace .marionette
```

The same shape embedded in your app:

```python
from marionette import CodeRuntime

runtime = CodeRuntime.from_base(".marionette", venv="managed")

async with runtime:
    result = await runtime.run("""
slug = await tools.text.slugify(text="Hello Docs")
workflow = await workflows.format_report(slug=slug)
await artifacts.save("quickstart.json", {"slug": slug, "workflow": workflow})
{"slug": slug, "workflow": workflow}
""")
```

For trusted local automation, `CodeRuntime.from_base(...)` and `CodeRuntime.local(...)` use a persistent local Python subprocess. For local hard sandboxing, use Deno/Pyodide:

```python
from marionette import CodeRuntime, Sandbox

locked = CodeRuntime.sandboxed(".marionette-sandbox", sandbox=Sandbox.locked())
open_for_host_access = CodeRuntime.sandboxed(".marionette-sandbox", sandbox=Sandbox.open())
```

Deno/Pyodide is the local sandbox path: locked mode uses Deno permissions to deny raw host file, network, and command access, while open mode intentionally allows that host access. Local subprocess execution remains the trusted convenience path and is not a hard adversarial sandbox.

## Declarative tools

Workspace `tools/` directories can contain YAML, YML, or JSON definitions. CLI recipes, HTTP endpoints, and MCP sessions all become generated bindings such as `await tools.text.slugify(...)`, `await tools.api.get_user(...)`, and `await tools.clock.now(...)`.

```yaml
name: api
type: http
description: Internal API tools
base_url: http://127.0.0.1:8080
endpoints:
  get_user:
    method: GET
    path: /users/{user_id}
    params:
      user_id: {}
      verbose:
        required: false
```

```yaml
name: clock
type: mcp
description: Existing MCP client/session tools
session_factory: myapp.mcp:create_clock_session
```

The MCP `session_factory` is a dotted Python callable that returns an initialized session object with `list_tools()` and `call_tool(...)`; this keeps secrets and client setup in application code rather than embedding executable code in declarative files.

## MCP/server path

Expose the same runtime to MCP-style clients with one command:

```bash
marionette-mcp --base .marionette
```

The command supports stdio by default and can also serve HTTP with `/health`, `/tools`, `/rpc`, and a lightweight `/events` SSE readiness stream. Use flags to choose local, Deno/Pyodide, or remote-satellite execution; file or Redis storage; workspace IDs; dependency policy; timeout; sandbox policy; and authentication for remote execution. For HTTP clients, pass `--http-auth-token` or set `MARIONETTE_MCP_AUTH_TOKEN` to require bearer auth for `/tools`, `/rpc`, and `/events` while keeping `/health` public.

## Storage review and promotion

Operators can inspect, diff, copy, and pull reviewable workspace state with the storage CLI:

```bash
marionette-store bootstrap --source ./reviewed-state --target .marionette --type all --clear
marionette-store list --target .marionette --type all
marionette-store diff --source ./reviewed-state --target .marionette --type all
marionette-store pull --target .marionette --dest ./review-copy --type all
```

The same commands can operate on Redis-backed shared storage by using a Redis URL as the source or target and scoping it with a prefix/workspace:

```bash
marionette-store bootstrap --source ./reviewed-state --target redis://localhost:6379/0 --redis-prefix shared --workspace-id team-a --type all --clear
marionette-store pull --target redis://localhost:6379/0 --redis-prefix shared --workspace-id team-a --dest ./review-copy --type all
```

The CLI is deterministic JSON output by design so CI can review agent-created workflows, dependency files, declarative tool definitions, and artifacts before promotion.

## Workflow and artifact lifecycle

Workflows keep version history when updated. Use `await runtime.workflow_history("name")` or `await workflows.history("name")` to inspect versions, pass `expected_version=...` to `update_workflow(...)` / `workflows.update(...)` for optimistic concurrency, and use `export_workflow(...)` / `import_workflow(...)` for review, rollback, and promotion. Artifacts can be searched by text, prefix, and metadata with `search_artifacts(...)` / `artifacts.search(...)`, then moved between workspaces with `export_artifact(...)` / `import_artifact(...)` using explicit overwrite controls.

## Dependency reproducibility and diagnostics

Dependencies are explicit runtime state. Agent code can inspect the reproducible configured set with `await deps.status()`, which reports packages, a stable hash, the dependency store, whether runtime mutation is enabled, and persisted metadata. File workspaces write that metadata to `requirements.lock.json` beside `requirements.txt`.

Install and sync calls return structured results with `installed`, `already_present`, `failed`, and `diagnostics` fields so production logs can retain the package, command, return code, and installer output tail for failed local installs. Runtime mutation remains disabled unless the embedding app or CLI enables it.

## Remote satellite/container path

For stronger deployment boundaries, run an authenticated satellite and connect clients with `CodeRuntime.remote(...)`:

```bash
export MARIONETTE_AUTH_TOKEN="$(python - <<'PY'
import secrets
print(secrets.token_urlsafe(32))
PY
)"
marionette-satellite serve --host 127.0.0.1 --port 8765 --storage-root .marionette-satellite --tools .marionette/tools
```

`--tools` loads the same declarative YAML tool directories used by local workspaces, so remote sessions can call generated bindings such as `await tools.text.slugify(...)` without writing a custom satellite server.

For local development only, `--insecure-local-dev` disables auth explicitly. To generate container argv without shell interpolation:

```bash
marionette-satellite plan --image ghcr.io/acme/marionette-satellite:latest --auth-token "$MARIONETTE_AUTH_TOKEN"
```

For a hosted deployment layout with Redis, secrets, health checks, and smoke validation, see:

```bash
docker compose -f examples/hosted_deployment/compose.yaml up --build
python examples/hosted_deployment/smoke.py --auth-token "$MARIONETTE_AUTH_TOKEN" --redis-url redis://localhost:6379/0 --image marionette-satellite:local
```

Clients can then use:

```python
import os

from marionette import CodeRuntime

runtime = CodeRuntime.remote(
    base_url="http://127.0.0.1:8765",
    auth_token=os.environ["MARIONETTE_AUTH_TOKEN"],
)
```

## Production policy and audit

`policy_middleware` lets you approve, deny, rewrite, and audit tool calls before providers execute. Use `boundary_policy_middleware` when policy needs to cover the whole host boundary: code execution, tools, artifacts, workflows, and dependency mutations. This example proves allowed and denied tool calls and prints the structured audit evidence:

```bash
python examples/production_policy.py --workspace .marionette-production
```

For health and readiness reporting, use `check_runtime_health(runtime)` to report configured storage, tools, workflows, dependency policy, and executor capability evidence without leaking secrets.

## Copilot SDK integration

The Copilot SDK example exposes Marionette as one real agent tool and has a deterministic smoke path for environments without live Copilot credentials:

```bash
python examples/copilot_sdk_agent/agent.py --smoke --workspace .marionette-copilot
python examples/copilot_sdk_agent/agent.py --smoke --satellite --workspace .marionette-copilot-remote
python examples/copilot_sdk_agent/agent.py --smoke --satellite --redis-url redis://localhost:6379/0 --workspace-id copilot-container-demo
```

For the deployable shape, run Redis as the persistent state backend, run a satellite container that contains the Copilot example's tool providers, and point the Copilot SDK agent at that already-running satellite:

```bash
docker run --rm --name marionette-redis -p 6379:6379 redis:7

export MARIONETTE_AUTH_TOKEN="$(python - <<'PY'
import secrets
print(secrets.token_urlsafe(32))
PY
)"
export MARIONETTE_REDIS_URL="redis://host.docker.internal:6379/0"

docker run --rm -p 8765:8080 \
  -e MARIONETTE_AUTH_TOKEN \
  -e MARIONETTE_REDIS_URL \
  -e MARIONETTE_WORKSPACE_ID=copilot-container-demo \
  your-marionette-copilot-example-image:latest \
  python examples/copilot_sdk_agent/agent.py --serve-satellite --host 0.0.0.0 --port 8080

uv run --extra copilot python examples/copilot_sdk_agent/agent.py \
  --satellite-url http://127.0.0.1:8765 \
  --auth-token "$MARIONETTE_AUTH_TOKEN"
```

Artifacts, workflows, dependencies, and vector cache entries live under the Redis prefix/workspace, so a recreated satellite container can reopen the same workflow storage. The generic `marionette-satellite serve` command also supports `MARIONETTE_REDIS_URL`/`--redis-url`; the Copilot example uses `--serve-satellite` so the container has the example's Python, CLI, and HTTP providers registered.

## Capability boundaries

Marionette separates requested policy from what an executor can actually enforce. Local subprocess execution is useful for trusted or semi-trusted developer workflows and policy-mediated capabilities, but it is not a hard adversarial sandbox for raw Python file, network, or process escapes. Deno/Pyodide and remote satellite/container deployments provide stronger isolation stories and report their supported enforcement boundaries through runtime capabilities and health checks.
