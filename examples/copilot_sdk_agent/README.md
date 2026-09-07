# Copilot SDK agent + Marionette

This example gives a GitHub Copilot SDK agent one custom tool, `marionette_python`.
Copilot must solve a small incident-analysis task by writing Python inside an explicit
Marionette `Session`. The session owns one interpreter for the entire Copilot turn;
the adapter returned by `session.as_tool()` borrows that already-open session and
never owns its lifetime.

The borrowed tool follows the platform contract:

- the agent-facing input accepts only `code`; the execution deadline is a host
  property (the 60-second `as_tool` default, finite and positive) that Copilot
  cannot extend from its tool call;
- the adapter opts into `include_events=True` because it reports event-count
  telemetry; the payload it returns to Copilot is otherwise the compact
  `status`/`value`/`stdout`/`stderr`/`error` serialization; and
- closing the session invalidates the borrowed tool, and a call that exhausts the
  deadline retires the session like any other timeout.

The task exercises real capabilities:

- host-mediated Python, CLI, and HTTP providers;
- artifact persistence;
- workflow creation and generated workflow invocation;
- dependency inspection;
- scoped streaming and serialized `RunResult` events; and
- explicit runtime, session, worker, and provider cleanup.

Startup order is validate-first: arguments are checked before the runbook server,
storage, or Runtime are allocated, and any failure tears down what was already
started. When Copilot reports a terminal session event — `SessionErrorData`,
`SessionShutdownData`, or an aborted idle — the example stops waiting for idle and
fails with the SDK's message after cleaning up the session and runtime.

## Deterministic local smoke path

The smoke path does not call Copilot. It consumes the same session stream that the
Copilot tool uses:

```bash
uv run --extra copilot python examples/copilot_sdk_agent/agent.py --smoke
```

State is file-backed under `.marionette-copilot-example` by default. Use Redis for
shared state when Redis is available:

```bash
uv run --extra copilot --extra redis \
  python examples/copilot_sdk_agent/agent.py \
  --smoke \
  --redis-url redis://localhost:6379/0 \
  --redis-prefix marionette \
  --workspace-id copilot-container-demo
```

## Run with GitHub Copilot SDK

Install and authenticate the GitHub Copilot CLI, then install the Copilot extra:

```bash
uv run --extra copilot python examples/copilot_sdk_agent/agent.py
```

The agent is instructed to use only `marionette_python`; it must fetch incidents and
a runbook, call the CLI slugifier, save artifacts, create and invoke a workflow, and
report the resulting evidence.

## Remote worker versus hosted Runtime

The example keeps these choices separate:

- `--worker-url` constructs a local `Runtime` with local tools, storage, and policy,
  then gives each Runtime session a `RemotePython` executor. Only the interpreter
  runs through the authenticated worker channel; host capabilities remain owned by
the initiating process.
- `--remote-url` uses `RuntimeClient.connect` and opens a session on a hosted Runtime.
  The hosted process owns tools, storage, policy, and worker creation. No local
  providers or storage are silently mixed into this mode.

Start the example's authenticated server in one terminal:

```bash
export MARIONETTE_AUTH_TOKEN="$(python -c 'import secrets; print(secrets.token_urlsafe(32))')"
uv run --extra copilot python examples/copilot_sdk_agent/agent.py \
  --serve-satellite \
  --host 127.0.0.1 \
  --port 8765 \
  --auth-token "$MARIONETTE_AUTH_TOKEN"
```

Connect as a whole hosted Runtime from another terminal:

```bash
uv run --extra copilot python examples/copilot_sdk_agent/agent.py \
  --remote-url http://127.0.0.1:8765 \
  --auth-token "$MARIONETTE_AUTH_TOKEN" \
  --smoke
```

To exercise only the remote worker boundary while retaining local host ownership,
keep the server running and use its worker channel:

```bash
uv run --extra copilot python examples/copilot_sdk_agent/agent.py \
  --worker-url http://127.0.0.1:8765 \
  --auth-token "$MARIONETTE_AUTH_TOKEN" \
  --smoke
```

The worker endpoint is authenticated. Session cancellation, timeout, and process
cleanup happen when the explicit session context exits; a timed-out session is not
silently reset and reused.

## Container satellite + Redis persistence

The hosted deployment example provides a generic Redis-backed container shape. For
this Copilot-specific server, pass Redis settings to `--serve-satellite`:

```bash
export MARIONETTE_AUTH_TOKEN="$(python -c 'import secrets; print(secrets.token_urlsafe(32))')"
export MARIONETTE_REDIS_URL="redis://host.docker.internal:6379/0"

uv run --extra copilot --extra redis \
  python examples/copilot_sdk_agent/agent.py \
  --serve-satellite \
  --host 0.0.0.0 \
  --port 8080 \
  --auth-token "$MARIONETTE_AUTH_TOKEN" \
  --redis-url "$MARIONETTE_REDIS_URL" \
  --redis-prefix marionette \
  --workspace-id copilot-container-demo
```

For Docker Compose and a ready Redis service, see
`examples/hosted_deployment/`. `/health` is the public health probe; Runtime and
worker operations require the bearer token. No vendor-specific executor is implied:
container or gVisor isolation is a deployment decision around the server, not an
adapter supplied by this example.
