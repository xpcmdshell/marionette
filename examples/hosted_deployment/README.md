# Hosted Marionette satellite deployment

This example is a minimal hosted/container deployment shape for Marionette:

- `Dockerfile` builds a satellite image with the `redis` extra installed.
- `compose.yaml` starts Redis plus an authenticated satellite service.
- `smoke.py` validates the command/env/health-check wiring without requiring Docker or Redis.

```bash
export MARIONETTE_AUTH_TOKEN="$(python -c 'import secrets; print(secrets.token_urlsafe(32))')"
docker compose -f examples/hosted_deployment/compose.yaml up --build
curl -H "Authorization: Bearer $MARIONETTE_AUTH_TOKEN" http://127.0.0.1:8080/health
```

The satellite persists artifacts, workflows, dependencies, and vector cache state under `MARIONETTE_REDIS_URL`, `MARIONETTE_REDIS_PREFIX`, and `MARIONETTE_WORKSPACE_ID`. The health endpoint is available at `http://127.0.0.1:8080/health`; authenticated clients should use the same bearer token when connecting with `CodeRuntime.remote(...)`.

Validate the deployment wiring in CI without external services:

```bash
python examples/hosted_deployment/smoke.py \
  --auth-token "$MARIONETTE_AUTH_TOKEN" \
  --redis-url redis://localhost:6379/0 \
  --image marionette-satellite:local \
  --workspace-id hosted-demo
```
