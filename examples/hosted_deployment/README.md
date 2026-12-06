# Hosted Marionette runtime deployment

An authenticated container deployment of `marionette-satellite` with Redis persistence:

- `Dockerfile`: builds an image with `marionette[redis]` and launches `marionette-satellite serve`.
- `compose.yaml`: runs Redis alongside the satellite service.
- `smoke.py`: prints the resolved redacted command and environment wiring offline.

## Start with Docker Compose

Set a bearer token and start the stack:

```bash
export MARIONETTE_AUTH_TOKEN="$(python -c 'import secrets; print(secrets.token_urlsafe(32))')"
docker compose -f examples/hosted_deployment/compose.yaml up --build
```

Verify the health endpoint:

```bash
curl http://127.0.0.1:8080/health
```

## Connect from Python (`RuntimeClient`)

All Runtime and worker endpoints require the bearer token:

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

The server's executor factory selects where sessions run and applies its own `sync_deps` policy. State persists in Redis under `MARIONETTE_REDIS_URL`, `MARIONETTE_REDIS_PREFIX`, and `MARIONETTE_WORKSPACE_ID` (change the workspace ID before sharing a Redis instance across apps).

## Preview wiring offline

```bash
python examples/hosted_deployment/smoke.py \
  --auth-token "$MARIONETTE_AUTH_TOKEN" \
  --redis-url redis://localhost:6379/0 \
  --image marionette-runtime:local \
  --workspace-id hosted-demo
```
