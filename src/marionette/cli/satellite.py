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
from marionette.sandbox import Sandbox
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
        choices=("local", "pyodide", "microsandbox"),
        help="Executor for satellite worker sessions: native Python, Deno/Pyodide, or a local Microsandbox microVM. Required.",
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
    serve.add_argument("--python", type=Path, help="Existing Python executable for local workers.")
    serve.add_argument(
        "--startup-timeout",
        type=float,
        help="Executor startup deadline in seconds; defaults to 30 (local) or 120 (pyodide and microsandbox).",
    )
    serve.add_argument(
        "--deno-executable",
        help="Host Deno binary for Pyodide or Microsandbox; defaults to 'deno'.",
    )
    serve.add_argument(
        "--deno-dir", type=Path, help="Host Deno cache directory for Pyodide or Microsandbox."
    )
    serve.add_argument(
        "--sandbox-fs",
        choices=("vfs", "real"),
        help=(
            "Pyodide filesystem: private vfs (default) or real paths shared with native tools. "
            "Real exposes the local host for Pyodide, only the VM for Microsandbox."
        ),
    )
    serve.add_argument(
        "--sandbox-network",
        choices=("deny", "deps-only", "allow"),
        help="Deno script network access; defaults to deny. Use deps-only for package downloads.",
    )
    serve.add_argument(
        "--sandbox-commands",
        choices=("deny", "allow"),
        help="Deno script subprocess access; defaults to deny. Explicit tools are not restricted by this flag.",
    )
    serve.add_argument(
        "--microsandbox-image",
        help="Microsandbox guest image; defaults to 'python:3.13-slim'.",
    )
    serve.add_argument(
        "--microsandbox-cpus",
        type=int,
        help="Positive virtual CPU count for the Microsandbox guest; defaults to 1.",
    )
    serve.add_argument(
        "--microsandbox-memory-mb",
        type=int,
        help="Positive guest memory allocation in MiB for Microsandbox; defaults to 1024.",
    )
    serve.add_argument(
        "--microsandbox-network",
        choices=("public", "none"),
        help="Microsandbox guest network policy; defaults to 'public'.",
    )
    serve.add_argument(
        "--microsandbox-workspace",
        type=Path,
        help="Source directory copied to each microVM's private tool workspace.",
    )
    serve.add_argument(
        "--microsandbox-tool-factory",
        help="Importable module:factory returning the microVM's ToolRegistry.",
    )
    serve.add_argument(
        "--microsandbox-env",
        action="append",
        metavar="NAME",
        help="Copy this named environment variable into each microVM. May be repeated.",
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
            "an explicit executor is required: pass --executor local, pyodide, or microsandbox"
        )
    if args.startup_timeout is not None and (
        not math.isfinite(args.startup_timeout) or args.startup_timeout <= 0
    ):
        raise ConfigError("--startup-timeout must be a finite positive number of seconds")
    local_flags = args.work_root is not None or args.python is not None
    deno_flags = args.deno_executable is not None or args.deno_dir is not None
    sandbox_flags = any(
        value is not None
        for value in (args.sandbox_fs, args.sandbox_network, args.sandbox_commands)
    )
    microsandbox_flags = (
        args.microsandbox_image is not None
        or args.microsandbox_cpus is not None
        or args.microsandbox_memory_mb is not None
        or args.microsandbox_network is not None
        or args.microsandbox_workspace is not None
        or args.microsandbox_tool_factory is not None
        or args.microsandbox_env is not None
    )
    if args.executor == "pyodide" and local_flags:
        raise ConfigError(
            "--work-root and --python configure local Python workers and cannot be combined with --executor pyodide"
        )
    if args.executor == "local" and deno_flags:
        raise ConfigError(
            "--deno-executable and --deno-dir require --executor pyodide or microsandbox"
        )
    if args.executor == "local" and sandbox_flags:
        raise ConfigError("--sandbox-* options require --executor pyodide or microsandbox")
    if args.executor != "microsandbox" and microsandbox_flags:
        raise ConfigError("--microsandbox-* options require --executor microsandbox")
    if args.executor == "microsandbox":
        if local_flags:
            raise ConfigError(
                "--work-root and --python configure local Python workers and cannot be combined with --executor microsandbox"
            )
        if args.microsandbox_cpus is not None and args.microsandbox_cpus <= 0:
            raise ConfigError("--microsandbox-cpus must be a positive integer")
        if args.microsandbox_memory_mb is not None and args.microsandbox_memory_mb <= 0:
            raise ConfigError("--microsandbox-memory-mb must be a positive integer")
        if args.microsandbox_tool_factory and args.tools:
            raise ConfigError("--microsandbox-tool-factory owns tool configuration; omit --tools")
        for name in args.microsandbox_env or ():
            if name not in os.environ:
                raise ConfigError(f"Guest environment variable is not set: {name}")


def _executor_from_args(args: argparse.Namespace, work_root: Path) -> Any:
    sandbox = Sandbox(
        fs=args.sandbox_fs or "vfs",
        network=args.sandbox_network or "deny",
        commands=args.sandbox_commands or "deny",
    )
    if args.executor == "pyodide":
        return Pyodide(
            deno_executable=args.deno_executable or "deno",
            deno_dir=args.deno_dir,
            sandbox=sandbox,
            startup_timeout=120.0 if args.startup_timeout is None else args.startup_timeout,
        )
    if args.executor == "microsandbox":
        from marionette.executors.microsandbox import MicrosandboxPython

        storage_root = args.storage_root or Path.cwd() / ".marionette-satellite"
        base = storage_root / "workspace" if args.redis_url else storage_root
        auto_tools = (base / "tools").expanduser().resolve()
        tool_paths = (
            ()
            if args.microsandbox_tool_factory
            else tuple(
                dict.fromkeys(
                    (
                        *((auto_tools,) if auto_tools.is_dir() else ()),
                        *(path.expanduser().resolve() for path in args.tools or ()),
                    )
                )
            )
        )
        return MicrosandboxPython(
            image=args.microsandbox_image or "python:3.13-slim",
            cpus=1 if args.microsandbox_cpus is None else args.microsandbox_cpus,
            memory_mb=(
                1024 if args.microsandbox_memory_mb is None else args.microsandbox_memory_mb
            ),
            network=args.microsandbox_network or "public",
            sandbox=sandbox,
            workspace=args.microsandbox_workspace,
            tools=tool_paths,
            tool_factory=args.microsandbox_tool_factory,
            env={name: os.environ[name] for name in args.microsandbox_env or ()},
            deno_executable=args.deno_executable or "deno",
            deno_dir=args.deno_dir,
            startup_timeout=120.0 if args.startup_timeout is None else args.startup_timeout,
        )
    return LocalPython(
        workdir=work_root / f"worker-{uuid4().hex}",
        python=args.python,
        startup_timeout=30.0 if args.startup_timeout is None else args.startup_timeout,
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
    if args.executor == "microsandbox":
        runtime = Runtime(storage=storage)
        tool_health = {"scope": "session"}
    else:
        base_providers = tuple(load_tool_providers(auto_tool_path))
        extra_providers = tuple(
            provider for path in tool_paths for provider in load_tool_providers(path)
        )
        health_providers = base_providers + extra_providers
        runtime = Runtime.from_base(base, storage=storage, tools=extra_providers)
        tool_health = {
            "count": len(health_providers),
            "namespaces": sorted({provider.namespace for provider in health_providers}),
        }

    def executor_factory() -> Any:
        return _executor_from_args(args, work_root)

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
            "tools": tool_health,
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
