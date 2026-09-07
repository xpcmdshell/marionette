# Hosted Marionette runtime deployment

This example is a small authenticated container deployment shape:

- `Dockerfile` builds an image with the Redis extra and runs
  `marionette-satellite serve`;
- `compose.yaml` starts Redis and the runtime service; and
- `smoke.py` prints the resolved deployment plan without requiring Docker or Redis.

Set the token before starting the stack:

```bash
export MARIONETTE_AUTH_TOKEN="$(python -c 'import secrets; print(secrets.token_urlsafe(32))')"
docker compose -f examples/hosted_deployment/compose.yaml up --build
```

The public health probe is:

```bash
curl http://127.0.0.1:8080/health
```

Runtime operations and the authenticated worker channel require the same bearer
token. A Python application connecting to this hosted Runtime uses the whole
`RuntimeClient`, not the local `RemotePython` worker executor:

```python
import asyncio
import os

from marionette import RuntimeClient


async def main() -> None:
    async with RuntimeClient.connect(
        "http://127.0.0.1:8080",
        token=os.environ["MARIONETTE_AUTH_TOKEN"],
    ) as client:
        async with client.session(timeout=30) as session:
            result = await session.run("42")
            result.raise_for_status()
            print(result.value)


asyncio.run(main())
```

The client never chooses an executor: the server's `executor_factory` decides where
interpreters run, and the server applies its own `sync_deps` policy when a session
opens. Client sessions expose the same `start()`/`close()` lifecycle and
`as_tool()` borrowing as local sessions.

The service persists artifacts, workflows, dependency state, and vector indexes in
Redis using `MARIONETTE_REDIS_URL`, `MARIONETTE_REDIS_PREFIX`, and
`MARIONETTE_WORKSPACE_ID`. The default Compose values are intentionally scoped to
this example; change the workspace ID before sharing a Redis instance.
If `--storage-root` is also supplied, it provides the local configuration and worker
root; Redis remains the durable storage backend.

To inspect the command and environment wiring without external services:

```bash
python examples/hosted_deployment/smoke.py \
  --auth-token "$MARIONETTE_AUTH_TOKEN" \
  --redis-url redis://localhost:6379/0 \
  --image marionette-runtime:local \
  --workspace-id hosted-demo
```

This smoke command prints a redacted plan; it does not claim that Docker or Redis
is running. The server's worker factory uses native `LocalPython` by default. A
container runtime can add deployment isolation, but Marionette does not advertise a
vendor-specific gVisor adapter.
