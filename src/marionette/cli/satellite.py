from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from marionette.cli._shared import (
    LOCAL_STARTUP_TIMEOUT,
    add_executor_options,
    build_microsandbox_executor,
    build_pyodide_executor,
    validate_executor_options,
    validate_startup_timeout,
)
from marionette.config import WorkspaceConfig
from marionette.executors import ContainerRunPlan
from marionette.executors.base import SubprocessWorkerConnection
from marionette.executors.local import LocalPython
from marionette.redis_storage import RedisStorage
from marionette.runtime import Runtime
from marionette.satellite import SatelliteServer
from marionette.storage import FileStorage
from marionette.tool_config import ToolConfig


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
    serve.add_argument(
        "--config",
        type=Path,
        help="Path to a marionette.toml workspace manifest defining workspace, executor, tools, and policy.",
    )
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
    serve.add_argument(
        "--tool-factory",
        help="Importable module:factory returning the session ToolRegistry; replaces workspace tools.",
    )
    serve.add_argument("--work-root", type=Path)
    serve.add_argument("--python", type=Path, help="Existing Python executable for local workers.")
    add_executor_options(serve)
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
    if not args.auth_token and not args.insecure_local_dev:
        raise ConfigError("satellite auth token is required unless --insecure-local-dev is set")
    if args.auth_token and args.insecure_local_dev:
        raise ConfigError("--auth-token and --insecure-local-dev are mutually exclusive")
    if args.config is not None:
        conflicting = [
            flag
            for flag, attr in (
                ("--executor", "executor"),
                ("--storage-root", "storage_root"),
                ("--redis-url", "redis_url"),
                ("--redis-prefix", "redis_prefix"),
                ("--workspace-id", "workspace_id"),
                ("--tools", "tools"),
                ("--tool-factory", "tool_factory"),
                ("--work-root", "work_root"),
                ("--python", "python"),
                ("--startup-timeout", "startup_timeout"),
                ("--deno-executable", "deno_executable"),
                ("--deno-dir", "deno_dir"),
                ("--sandbox-fs", "sandbox_fs"),
                ("--sandbox-network", "sandbox_network"),
                ("--sandbox-commands", "sandbox_commands"),
                ("--microsandbox-image", "microsandbox_image"),
                ("--microsandbox-cpus", "microsandbox_cpus"),
                ("--microsandbox-memory-mb", "microsandbox_memory_mb"),
                ("--microsandbox-network", "microsandbox_network"),
                ("--microsandbox-workspace", "microsandbox_workspace"),
                ("--microsandbox-env", "microsandbox_env"),
            )
            if getattr(args, attr, None) is not None
        ]
        if conflicting:
            raise ConfigError(
                f"{', '.join(conflicting)} cannot be combined with --config; "
                "configure workspace, executor, and tools inside the manifest file"
            )
        try:
            WorkspaceConfig.from_file(args.config)
        except (OSError, ValueError) as exc:
            raise ConfigError(str(exc)) from exc
        return
    args.redis_url = args.redis_url or os.environ.get("MARIONETTE_REDIS_URL")
    args.redis_prefix = (
        args.redis_prefix or os.environ.get("MARIONETTE_REDIS_PREFIX") or "marionette"
    )
    args.workspace_id = args.workspace_id or os.environ.get("MARIONETTE_WORKSPACE_ID") or "default"
    if args.storage_root is None and args.redis_url is None:
        raise ConfigError("--storage-root or --redis-url is required")
    if args.executor is None:
        raise ConfigError(
            "an explicit executor is required: pass --executor local, pyodide, or microsandbox"
        )
    validate_startup_timeout(args.startup_timeout, ConfigError)
    validate_executor_options(
        args,
        local_flags=args.work_root is not None or args.python is not None,
        local_flag_names="--work-root and --python",
        error_cls=ConfigError,
    )


@dataclass(frozen=True, slots=True)
class _SatelliteLocalPython(LocalPython):
    """LocalPython variant that owns and cleans up its satellite-generated workdir."""

    work_root: Path | None = None

    async def open(self, *, tools: ToolConfig | None = None) -> Any:
        if self.work_root is None:
            return await super().open(tools=tools)
        root = self.work_root.expanduser().resolve()
        root.mkdir(parents=True, exist_ok=True)
        owned_dir = Path(tempfile.mkdtemp(prefix="worker-", dir=root))
        delegate = LocalPython(
            workdir=owned_dir,
            python=self.python,
            venv_path=self.venv_path,
            startup_timeout=self.startup_timeout,
        )
        try:
            connection = await delegate.open(tools=tools)
        except BaseException:
            import shutil

            shutil.rmtree(owned_dir, ignore_errors=True)
            raise
        if isinstance(connection, SubprocessWorkerConnection):
            connection._cleanup_paths = (*connection._cleanup_paths, owned_dir)
        return connection


def _executor_from_args(args: argparse.Namespace, work_root: Path) -> Any:
    if args.executor == "pyodide":
        return build_pyodide_executor(args)
    if args.executor == "microsandbox":
        return build_microsandbox_executor(args)
    return _SatelliteLocalPython(
        work_root=work_root,
        python=args.python,
        startup_timeout=(
            LOCAL_STARTUP_TIMEOUT if args.startup_timeout is None else args.startup_timeout
        ),
    )


def build_server_from_args(args: argparse.Namespace) -> SatelliteServer:
    if args.config is not None:
        config = WorkspaceConfig.from_file(args.config)
        runtime = config.build_runtime()
        try:
            storage = runtime.storage
            if isinstance(storage, RedisStorage):
                storage_kind = "redis"
            elif isinstance(storage, FileStorage):
                storage_kind = "file"
            else:
                storage_kind = "memory"
            return SatelliteServer(
                runtime,
                executor_factory=config.executor_factory(),
                auth_token=args.auth_token,
                insecure=args.insecure_local_dev,
                host=args.host,
                port=args.port,
                max_timeout=args.max_timeout,
                health_metadata={
                    "auth": "disabled-local-dev" if args.insecure_local_dev else "bearer-token",
                    "workspace_id": str(config.workspace.get("workspace_id", "default")),
                    "storage": storage_kind,
                    "executor": config.executor_type,
                    "tools": {"scope": "session"},
                },
            )
        except BaseException:
            close_storage = getattr(runtime.storage, "close", None)
            if callable(close_storage):
                close_storage()
            raise
    storage_root = args.storage_root or Path.cwd() / ".marionette-satellite"
    work_root = args.work_root or storage_root / "sessions"
    base = (storage_root / "workspace" if args.redis_url else storage_root).expanduser().resolve()
    try:
        tools: ToolConfig | None
        if args.tool_factory is not None:
            tools = ToolConfig.factory(args.tool_factory)
        else:
            auto_tools = base / "tools"
            explicit_tools = tuple(path.expanduser().resolve() for path in args.tools or ())
            if explicit_tools:
                candidates = (
                    (auto_tools, *explicit_tools) if auto_tools.is_dir() else explicit_tools
                )
                tools = ToolConfig.directory(*dict.fromkeys(candidates))
            elif auto_tools.is_dir() and any(auto_tools.iterdir()):
                tools = ToolConfig.directory(auto_tools)
            else:
                tools = None
    except (OSError, ValueError) as exc:
        raise ConfigError(str(exc)) from exc
    storage = _storage_from_args(args)
    runtime = Runtime(storage=storage, tools=tools)

    def executor_factory() -> Any:
        return _executor_from_args(args, work_root)

    return SatelliteServer(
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
            "tools": {"scope": "session"},
        },
    )


async def serve(args: argparse.Namespace) -> None:
    server = build_server_from_args(args)
    runtime = server.runtime
    storage = runtime.storage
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
