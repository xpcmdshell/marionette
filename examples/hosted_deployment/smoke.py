from __future__ import annotations

import argparse
import json
import sys
from urllib.parse import urlparse, urlunparse


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Print hosted Marionette deployment wiring.")
    parser.add_argument("--auth-token", required=True)
    parser.add_argument("--redis-url", required=True)
    parser.add_argument("--image", required=True)
    parser.add_argument("--workspace-id", default="hosted-demo")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", default="8080")
    args = parser.parse_args(argv)

    redacted_redis_url = _redact_url(args.redis_url)
    satellite_command = [
        "marionette-satellite",
        "serve",
        "--host",
        "0.0.0.0",
        "--port",
        str(args.port),
        "--executor",
        "local",
        "--auth-token",
        "$MARIONETTE_AUTH_TOKEN",
        "--redis-url",
        "$MARIONETTE_REDIS_URL",
        "--redis-prefix",
        "$MARIONETTE_REDIS_PREFIX",
        "--workspace-id",
        "$MARIONETTE_WORKSPACE_ID",
        "--venv",
        "managed",
    ]
    payload = {
        "image": args.image,
        "environment": {
            "MARIONETTE_AUTH_TOKEN": "<redacted>",
            "MARIONETTE_AUTH_TOKEN_CONFIGURED": bool(args.auth_token),
            "MARIONETTE_REDIS_URL": redacted_redis_url,
            "MARIONETTE_REDIS_PREFIX": "shared",
            "MARIONETTE_WORKSPACE_ID": args.workspace_id,
        },
        "healthcheck_url": f"http://{args.host}:{args.port}/health",
        "satellite_command": satellite_command,
        "client_probe": {
            "base_url": f"http://{args.host}:{args.port}",
            "uses": "RuntimeClient.connect(url, token=auth_token)",
        },
    }
    sys.stdout.write(json.dumps(payload, sort_keys=True) + "\n")


def _redact_url(value: str) -> str:
    parsed = urlparse(value)
    if parsed.password is None and parsed.username is None:
        return value
    host = parsed.hostname or ""
    if parsed.port is not None:
        host = f"{host}:{parsed.port}"
    return urlunparse(
        (
            parsed.scheme,
            f"<redacted>@{host}",
            parsed.path,
            parsed.params,
            parsed.query,
            parsed.fragment,
        )
    )


if __name__ == "__main__":
    main()
