from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
from pathlib import Path
from typing import Any

from marionette import CodeRuntime, ContainerRunPlan, FileStorage, LocalSubprocessExecutor, Sandbox, SatelliteServer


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
            sys.stdout.write(json.dumps({"base_url": plan.base_url, "argv": plan.argv()}, sort_keys=True) + "\n")
            return
        if args.command == "serve":
            validate_serve_args(args)
            asyncio.run(serve(args))
            return
        raise ConfigError(f"unknown command: {args.command}")
    except ConfigError as exc:
        parser.exit(2, f"{parser.prog}: error: {exc}\n")


class ConfigError(ValueError):
    pass


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Run or plan a Marionette satellite server.")
    subparsers = parser.add_subparsers(dest="command", required=True)

    serve = subparsers.add_parser("serve", help="Run the authenticated satellite HTTP server.")
    serve.add_argument("--host", default="127.0.0.1")
    serve.add_argument("--port", type=int, default=8080)
    serve.add_argument("--storage-root", type=Path, required=True)
    serve.add_argument("--workspace-id", default="default")
    serve.add_argument("--work-root", type=Path)
    serve.add_argument("--venv", choices=("managed", "existing", "ephemeral", "none"), default="managed")
    serve.add_argument("--python", type=Path)
    serve.add_argument("--auth-token")
    serve.add_argument("--insecure-local-dev", action="store_true")
    serve.add_argument("--max-timeout", type=float)
    serve.add_argument("--allow-runtime-deps", action="store_true")
    serve.add_argument("--sandbox", choices=("locked", "open"), default="locked")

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
    if not args.auth_token and not args.insecure_local_dev:
        raise ConfigError("satellite auth token is required unless --insecure-local-dev is set")
    if args.auth_token and args.insecure_local_dev:
        raise ConfigError("--auth-token and --insecure-local-dev are mutually exclusive")


async def serve(args: argparse.Namespace) -> None:
    storage = FileStorage(
        args.storage_root,
        workspace_id=args.workspace_id,
        allow_runtime_deps=bool(args.allow_runtime_deps),
    )
    work_root = args.work_root or args.storage_root / "sessions"

    def runtime_factory(session_id: str) -> CodeRuntime:
        return CodeRuntime.local(
            args.storage_root,
            executor=LocalSubprocessExecutor(
                workdir=work_root / session_id,
                venv=args.venv,
                python=args.python,
            ),
            storage=storage,
            sandbox=_sandbox(args.sandbox),
        )

    server = SatelliteServer(
        runtime_factory=runtime_factory,
        auth_token=args.auth_token,
        host=args.host,
        port=args.port,
        max_timeout=args.max_timeout,
        health_metadata={
            "auth": "disabled-local-dev" if args.insecure_local_dev else "bearer-token",
            "workspace_id": args.workspace_id,
        },
    )
    await server.start()
    try:
        await asyncio.Event().wait()
    finally:
        await server.close()


def _sandbox(name: str) -> Sandbox:
    if name == "open":
        return Sandbox(files="allow", network="allow", commands="allow")
    return Sandbox.locked()


if __name__ == "__main__":
    main()
