from __future__ import annotations

import argparse
import asyncio
import json
import math
import os
import sys
from pathlib import Path
from typing import Any
from uuid import uuid4

from marionette import ContainerRunPlan
from marionette.executors.deno import Pyodide
from marionette.executors.local import LocalPython
from marionette.redis_storage import RedisStorage
from marionette.runtime import Runtime
from marionette.satellite import SatelliteServer
from marionette.storage import FileStorage
from marionette.tools import load_tool_providers


class ConfigError(ValueError):
    pass


def main(argv: list[str] | None = None) -> None:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        if args.command == "plan":
            plan = ContainerRunPlan(
                image=args.image,
                runtime=args.runtime,
                host=args.host,
                host_port=args.host_port,
                container_port=args.container_port,
                auth_token=args.auth_token,
                storage_mount=args.storage_mount,
                memory=args.memory,
                cpus=args.cpus,
            )
            sys.stdout.write(
                json.dumps({"base_url": plan.base_url, "argv": plan.argv()}, sort_keys=True) + "\n"
            )
            return
        if args.command == "serve":
            validate_serve_args(args)
            asyncio.run(serve(args))
            return
        raise ConfigError(f"unknown command: {args.command}")
    except ConfigError as exc:
        parser.exit(2, f"{parser.prog}: error: {exc}\n")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Run or plan a Marionette satellite server.")
    subparsers = parser.add_subparsers(dest="command", required=True)

    serve = subparsers.add_parser("serve", help="Run the authenticated satellite Runtime server.")
    serve.add_argument("--host", default="127.0.0.1")
    serve.add_argument("--port", type=int, default=8080)
    serve.add_argument(
        "--executor",
        choices=("local", "pyodide"),
        help="Executor for satellite worker sessions: 'local' (native Python) or 'pyodide' (Deno sandbox). Required.",
    )
    serve.add_argument(
        "--storage-root",
        type=Path,
        help="Local tool, configuration, and worker root; may be combined with --redis-url.",
    )
    serve.add_argument(
        "--redis-url",
        help="Redis URL for durable state; combine with --storage-root for local runtime files.",
    )
    serve.add_argument("--redis-prefix")
    serve.add_argument("--workspace-id")
    serve.add_argument(
        "--tools",
        action="append",
        type=Path,
        help="Additional YAML/JSON tool definition directory.",
    )
    serve.add_argument("--work-root", type=Path)
    serve.add_argument(
        "--venv",
        choices=("managed", "existing", "ephemeral", "none"),
        help="Local executor venv mode; defaults to 'managed'.",
    )
    serve.add_argument("--python", type=Path)
    serve.add_argument(
        "--startup-timeout",
        type=float,
        help="Executor startup deadline in seconds; defaults to 30 (local) or 120 (pyodide).",
    )
    serve.add_argument(
        "--deno-executable", help="Pyodide executor Deno binary; defaults to 'deno'."
    )
    serve.add_argument(
        "--deno-dir", type=Path, help="Deno cache directory for the Pyodide executor."
    )
    serve.add_argument("--auth-token")
    serve.add_argument("--insecure-local-dev", action="store_true")
    serve.add_argument("--max-timeout", type=float)

    plan = subparsers.add_parser("plan", help="Print an explicit Docker/Podman satellite run plan.")
    plan.add_argument("--image", required=True)
    plan.add_argument("--runtime", default="docker")
    plan.add_argument("--host", default="127.0.0.1")
    plan.add_argument("--host-port", type=int, default=8080)
    plan.add_argument("--container-port", type=int, default=8080)
    plan.add_argument("--auth-token")
    plan.add_argument("--storage-mount", type=Path)
    plan.add_argument("--memory")
    plan.add_argument("--cpus", type=float)
    return parser


def validate_serve_args(args: argparse.Namespace) -> None:
    args.auth_token = args.auth_token or os.environ.get("MARIONETTE_AUTH_TOKEN")
    args.redis_url = args.redis_url or os.environ.get("MARIONETTE_REDIS_URL")
    args.redis_prefix = (
        args.redis_prefix or os.environ.get("MARIONETTE_REDIS_PREFIX") or "marionette"
    )
    args.workspace_id = args.workspace_id or os.environ.get("MARIONETTE_WORKSPACE_ID") or "default"
    if not args.auth_token and not args.insecure_local_dev:
        raise ConfigError("satellite auth token is required unless --insecure-local-dev is set")
    if args.auth_token and args.insecure_local_dev:
        raise ConfigError("--auth-token and --insecure-local-dev are mutually exclusive")
    if args.storage_root is None and args.redis_url is None:
        raise ConfigError("--storage-root or --redis-url is required")
    if args.executor is None:
        raise ConfigError(
            "an explicit executor is required: pass --executor local (native Python) or --executor pyodide (Deno sandbox)"
        )
    if args.startup_timeout is not None and (
        not math.isfinite(args.startup_timeout) or args.startup_timeout <= 0
    ):
        raise ConfigError("--startup-timeout must be a finite positive number of seconds")
    if args.executor == "pyodide":
        if args.work_root is not None:
            raise ConfigError(
                "--work-root configures local worker files and cannot be combined with --executor pyodide"
            )
        if args.venv is not None or args.python is not None:
            raise ConfigError(
                "--venv and --python configure the local Python executor and cannot be combined with --executor pyodide"
            )
    elif args.deno_executable is not None or args.deno_dir is not None:
        raise ConfigError(
            "--deno-executable and --deno-dir configure the Pyodide executor and cannot be combined with --executor local"
        )


async def serve(args: argparse.Namespace) -> None:
    storage = _storage_from_args(args)
    storage_root = args.storage_root or Path.cwd() / ".marionette-satellite"
    work_root = args.work_root or storage_root / "sessions"
    base = storage_root / "workspace" if args.redis_url else storage_root
    auto_tool_path = (base / "tools").resolve()
    tool_paths = tuple(
        path
        for path in (candidate.expanduser().resolve() for candidate in (args.tools or ()))
        if path != auto_tool_path
    )
    base_providers = tuple(load_tool_providers(auto_tool_path))
    extra_providers = tuple(
        provider for path in tool_paths for provider in load_tool_providers(path)
    )
    health_providers = base_providers + extra_providers
    runtime = Runtime.from_base(base, storage=storage, tools=extra_providers)

    def executor_factory() -> Any:
        if args.executor == "pyodide":
            return Pyodide(
                deno_executable=args.deno_executable or "deno",
                deno_dir=args.deno_dir,
                startup_timeout=120.0 if args.startup_timeout is None else args.startup_timeout,
            )
        return LocalPython(
            workdir=work_root / f"worker-{uuid4().hex}",
            venv=args.venv or "managed",
            python=args.python,
            startup_timeout=30.0 if args.startup_timeout is None else args.startup_timeout,
        )

    server = SatelliteServer(
        runtime,
        executor_factory=executor_factory,
        auth_token=args.auth_token,
        insecure=args.insecure_local_dev,
        host=args.host,
        port=args.port,
        max_timeout=args.max_timeout,
        health_metadata={
            "auth": "disabled-local-dev" if args.insecure_local_dev else "bearer-token",
            "workspace_id": args.workspace_id,
            "storage": "redis" if args.redis_url else "file",
            "executor": args.executor,
            "tools": {
                "count": len(health_providers),
                "namespaces": sorted({provider.namespace for provider in health_providers}),
            },
        },
    )
    try:
        await server.start()
        await asyncio.Event().wait()
    finally:
        await server.close()
        await runtime.close()
        close = getattr(storage, "close", None)
        if callable(close):
            close()


def _storage_from_args(args: argparse.Namespace) -> Any:
    if args.redis_url:
        return RedisStorage(
            url=args.redis_url,
            prefix=args.redis_prefix,
            workspace_id=args.workspace_id,
            allow_runtime_deps=False,
        )
    return FileStorage(args.storage_root, workspace_id=args.workspace_id, allow_runtime_deps=False)


if __name__ == "__main__":
    main()
