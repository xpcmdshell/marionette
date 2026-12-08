from __future__ import annotations

import argparse
import asyncio
import math
import os
from pathlib import Path
from typing import Any

import uvicorn

from marionette.agent_tool import TOOL_TIMEOUT_SECONDS
from marionette.cli._shared import (
    LOCAL_STARTUP_TIMEOUT,
    add_executor_options,
    build_microsandbox_executor,
    build_pyodide_executor,
    validate_executor_options,
    validate_startup_timeout,
)
from marionette.client import RuntimeClient
from marionette.config import WorkspaceConfig
from marionette.mcp_server import create_mcp_server, streamable_http_app
from marionette.redis_storage import RedisStorage
from marionette.runtime import Runtime
from marionette.tool_config import ToolConfig

# Flags that configure a local workspace/executor and are meaningless when the
# MCP server fronts a hosted satellite, which configures its own.
REMOTE_INAPPLICABLE_FLAGS = (
    ("--config", "config"),
    ("--base", "base"),
    ("--redis", "redis"),
    ("--redis-prefix", "redis_prefix"),
    ("--workspace-id", "workspace_id"),
    ("--tools", "tools"),
    ("--tool-factory", "tool_factory"),
    ("--executor", "executor"),
    ("--venv-path", "venv_path"),
    ("--python", "python"),
    ("--startup-timeout", "startup_timeout"),
    ("--no-sync-deps", "no_sync_deps"),
    ("--dangerously-allow-runtime-deps", "dangerously_allow_runtime_deps"),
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


class ConfigError(ValueError):
    pass


def main(argv: list[str] | None = None) -> None:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        validate_args(args)
        asyncio.run(_serve(args))
    except ConfigError as exc:
        parser.exit(2, f"{parser.prog}: error: {exc}\n")
    except Exception as exc:
        parser.exit(1, f"{parser.prog}: error: failed to start Marionette MCP server: {exc}\n")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Expose Marionette through the official MCP SDK.")
    parser.add_argument(
        "--config",
        type=Path,
        help="Path to a marionette.toml workspace manifest defining workspace, executor, tools, policy, and output budget.",
    )
    parser.add_argument(
        "--base",
        type=Path,
        help="Workspace directory with tools/, workflows/, artifacts/, requirements.txt.",
    )
    parser.add_argument("--redis", help="Redis URL for shared storage.")
    parser.add_argument("--redis-prefix", help="Redis key prefix; defaults to 'marionette'.")
    parser.add_argument(
        "--workspace-id", help="Workspace identifier for scoped storage; defaults to 'default'."
    )
    parser.add_argument(
        "--tools",
        action="append",
        type=Path,
        help="Additional YAML/JSON tool definition directory. May be provided multiple times.",
    )
    parser.add_argument(
        "--tool-factory",
        help="Importable module:factory returning the session ToolRegistry; replaces workspace tools.",
    )
    parser.add_argument(
        "--executor",
        choices=("local", "pyodide", "microsandbox"),
        help="Executor for local code runs: native Python, Deno/Pyodide, or a local Microsandbox microVM. Required unless --remote-url.",
    )
    parser.add_argument(
        "--remote-url", help="Hosted SatelliteServer URL; uses RuntimeClient for all operations."
    )
    parser.add_argument(
        "--auth-token",
        help="Bearer token for a hosted Runtime (with --remote-url). Defaults to $MARIONETTE_AUTH_TOKEN.",
    )
    parser.add_argument(
        "--venv-path",
        type=Path,
        help="Path for a new Marionette-owned local worker environment in stdio mode; must not exist.",
    )
    parser.add_argument(
        "--python", type=Path, help="Existing Python executable for the local worker."
    )
    parser.add_argument(
        "--execution-timeout",
        type=float,
        default=TOOL_TIMEOUT_SECONDS,
        help=f"Host-side code execution deadline in seconds; defaults to {TOOL_TIMEOUT_SECONDS:g}.",
    )
    add_executor_options(parser)
    parser.add_argument(
        "--no-sync-deps",
        action="store_true",
        default=None,
        help="Skip syncing pre-configured dependencies when a local session starts.",
    )
    parser.add_argument(
        "--dangerously-allow-runtime-deps",
        action="store_true",
        default=None,
        help="Allow agents to modify runtime dependencies for a local workspace.",
    )
    parser.add_argument("--transport", choices=("stdio", "http"), default="stdio")
    parser.add_argument(
        "--host", help="HTTP host when --transport http is used; defaults to 127.0.0.1."
    )
    parser.add_argument(
        "--port", type=int, help="HTTP port when --transport http is used; defaults to 8080."
    )
    parser.add_argument(
        "--http-auth-token",
        help="Bearer token required by the MCP Streamable HTTP endpoint.",
    )
    parser.add_argument(
        "--insecure-local-dev",
        action="store_true",
        help="Disable MCP HTTP auth for explicit local development.",
    )
    return parser


def validate_args(args: argparse.Namespace) -> None:
    """Reject explicitly provided flags that do not apply to the selected mode.

    Parser defaults are None sentinels, so an omitted flag stays None and only
    a flag present on the command line triggers rejection. Mode defaults are
    resolved later in runtime_from_args/executor_from_args.
    """
    validate_startup_timeout(args.startup_timeout, ConfigError)
    if not math.isfinite(args.execution_timeout) or args.execution_timeout <= 0:
        raise ConfigError("--execution-timeout must be a finite positive number of seconds")
    _validate_transport_args(args)
    if args.remote_url is not None:
        provided = [
            flag for flag, attr in REMOTE_INAPPLICABLE_FLAGS if getattr(args, attr) is not None
        ]
        if provided:
            raise ConfigError(
                f"{', '.join(provided)} cannot be combined with --remote-url; the hosted satellite "
                "configures its own workspace and executor (configure the executor on the satellite server)"
            )
        return
    if args.config is not None:
        conflicting = [
            flag
            for flag, attr in REMOTE_INAPPLICABLE_FLAGS
            if attr != "config" and getattr(args, attr) is not None
        ]
        if conflicting:
            raise ConfigError(
                f"{', '.join(conflicting)} cannot be combined with --config; "
                "configure workspace, executor, and tools inside the manifest file"
            )
        if args.auth_token is not None:
            raise ConfigError(
                "--auth-token requires --remote-url; local runtimes are not reached through a bearer token"
            )
        try:
            config = WorkspaceConfig.from_file(args.config)
        except (OSError, ValueError) as exc:
            raise ConfigError(str(exc)) from exc
        if args.transport == "http" and config.executor.get("venv_path") is not None:
            raise ConfigError(
                "[executor] venv_path cannot be combined with --transport http; "
                "omit it to create a temporary local worker environment for each HTTP client"
            )
        return
    if args.redis is None and (args.redis_prefix is not None or args.workspace_id is not None):
        raise ConfigError("--redis-prefix and --workspace-id require --redis")
    if args.auth_token is not None:
        raise ConfigError(
            "--auth-token requires --remote-url; local runtimes are not reached through a bearer token"
        )
    if args.executor is None:
        raise ConfigError(
            "an explicit executor is required: pass --executor local, pyodide, or microsandbox, "
            "or connect to a hosted satellite with --remote-url URL"
        )
    validate_executor_options(
        args,
        local_flags=args.venv_path is not None or args.python is not None,
        local_flag_names="--venv-path and --python",
        error_cls=ConfigError,
    )


def _validate_transport_args(args: argparse.Namespace) -> None:
    if args.transport == "stdio":
        http_flags = [
            flag
            for flag, value in (
                ("--host", args.host),
                ("--port", args.port),
                ("--http-auth-token", args.http_auth_token),
                ("--insecure-local-dev", True if args.insecure_local_dev else None),
            )
            if value is not None
        ]
        if http_flags:
            raise ConfigError(f"{', '.join(http_flags)} require --transport http")
    if args.transport == "http" and args.venv_path is not None:
        raise ConfigError(
            "--venv-path cannot be combined with --transport http; "
            "omit it to create a temporary local worker environment for each HTTP client"
        )


def runtime_from_args(args: argparse.Namespace) -> Runtime | RuntimeClient:
    if args.remote_url is not None:
        token = (
            args.auth_token
            if args.auth_token is not None
            else os.environ.get("MARIONETTE_AUTH_TOKEN")
        )
        try:
            return RuntimeClient.connect(args.remote_url, token=token)
        except ValueError as exc:
            raise ConfigError(str(exc)) from exc

    base = (args.base or Path.cwd() / ".marionette").expanduser().resolve()
    try:
        if args.tool_factory is not None:
            tools = ToolConfig.factory(args.tool_factory)
        else:
            auto_tools = base / "tools"
            auto_tools.mkdir(parents=True, exist_ok=True)
            tool_paths = dict.fromkeys(
                (auto_tools, *(path.expanduser().resolve() for path in args.tools or ()))
            )
            tools = ToolConfig.directory(*tool_paths)
    except (OSError, ValueError) as exc:
        raise ConfigError(str(exc)) from exc
    storage = _storage_from_args(args)
    return Runtime.from_base(
        base,
        storage=storage,
        tools=tools,
        allow_runtime_deps=args.dangerously_allow_runtime_deps is True,
    )


def executor_from_args(args: argparse.Namespace) -> Any:
    if args.executor == "local":
        from marionette.executors.local import LocalPython

        return LocalPython(
            venv_path=args.venv_path,
            python=args.python,
            startup_timeout=LOCAL_STARTUP_TIMEOUT
            if args.startup_timeout is None
            else args.startup_timeout,
        )
    if args.executor == "pyodide":
        return build_pyodide_executor(args)
    if args.executor == "microsandbox":
        return build_microsandbox_executor(args)
    raise ConfigError(
        "an explicit executor is required: pass --executor local, pyodide, or microsandbox, "
        "or connect to a hosted satellite with --remote-url URL"
    )


def _storage_from_args(args: argparse.Namespace) -> Any | None:
    if args.redis:
        return RedisStorage(
            url=args.redis,
            prefix=args.redis_prefix or "marionette",
            workspace_id=args.workspace_id or "default",
            allow_runtime_deps=args.dangerously_allow_runtime_deps is True,
        )
    return None


def close_runtime_resources(runtime: Any) -> None:
    storage = getattr(runtime, "storage", None)
    close = getattr(storage, "close", None)
    if callable(close):
        close()


async def _serve(args: argparse.Namespace) -> None:
    if args.transport == "http":
        if args.http_auth_token is None:
            args.http_auth_token = os.environ.get("MARIONETTE_MCP_AUTH_TOKEN")
        if args.http_auth_token and args.insecure_local_dev:
            raise ConfigError("--http-auth-token and --insecure-local-dev are mutually exclusive")
        if not args.http_auth_token and not args.insecure_local_dev:
            raise ConfigError("MCP HTTP auth token is required unless --insecure-local-dev is set")
    if args.config is not None:
        config = WorkspaceConfig.from_file(args.config)
        runtime = config.build_runtime()
        try:
            await runtime.start()
            executor = config.build_executor()
            server = create_mcp_server(
                runtime,
                executor=executor,
                execution_timeout=args.execution_timeout,
                sync_deps=config.sync_deps,
                output_budget=config.output_budget,
            )
            await _serve_transport(server, args)
        finally:
            await runtime.close()
            close_runtime_resources(runtime)
        return
    runtime = runtime_from_args(args)
    try:
        if isinstance(runtime, RuntimeClient):
            async with runtime:
                server = create_mcp_server(runtime, execution_timeout=args.execution_timeout)
                await _serve_transport(server, args)
            return
        await runtime.start()
        executor = executor_from_args(args)
        server = create_mcp_server(
            runtime,
            executor=executor,
            execution_timeout=args.execution_timeout,
            sync_deps=args.no_sync_deps is not True,
        )
        await _serve_transport(server, args)
    finally:
        if isinstance(runtime, Runtime):
            await runtime.close()
            close_runtime_resources(runtime)


async def _serve_transport(server: Any, args: argparse.Namespace) -> None:
    if args.transport == "stdio":
        await serve_stdio(server)
    else:
        await serve_http(
            server,
            host="127.0.0.1" if args.host is None else args.host,
            port=8080 if args.port is None else args.port,
            auth_token=args.http_auth_token,
        )


async def serve_stdio(server: Any) -> None:
    await server.run_stdio_async()


async def serve_http(server: Any, *, host: str, port: int, auth_token: str | None = None) -> None:
    app = streamable_http_app(server, token=auth_token)
    config = uvicorn.Config(app, host=host, port=port, log_level="warning", lifespan="on")
    await uvicorn.Server(config).serve()


if __name__ == "__main__":
    main()
