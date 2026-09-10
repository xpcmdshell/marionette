from __future__ import annotations

import argparse
import asyncio
import math
import os
from pathlib import Path
from typing import Any

import uvicorn

from marionette.agent_tool import TOOL_TIMEOUT_SECONDS
from marionette.client import RuntimeClient
from marionette.mcp_server import create_mcp_server, streamable_http_app
from marionette.redis_storage import RedisStorage
from marionette.runtime import Runtime
from marionette.sandbox import Sandbox
from marionette.storage import FileStorage
from marionette.tools import ToolProvider, load_tool_providers

LOCAL_STARTUP_TIMEOUT = 30.0
PYODIDE_STARTUP_TIMEOUT = 120.0
MICROSANDBOX_STARTUP_TIMEOUT = 120.0

# Flags that configure a local workspace/executor and are meaningless when the
# MCP server fronts a hosted satellite, which configures its own.
REMOTE_INAPPLICABLE_FLAGS = (
    ("--base", "base"),
    ("--redis", "redis"),
    ("--redis-prefix", "redis_prefix"),
    ("--workspace-id", "workspace_id"),
    ("--tools", "tools"),
    ("--executor", "executor"),
    ("--venv-path", "venv_path"),
    ("--python", "python"),
    ("--startup-timeout", "startup_timeout"),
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
    ("--microsandbox-tool-factory", "microsandbox_tool_factory"),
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
        "--startup-timeout",
        type=float,
        help=f"Executor startup deadline in seconds; defaults to {LOCAL_STARTUP_TIMEOUT:g} (local) or {PYODIDE_STARTUP_TIMEOUT:g} (pyodide and microsandbox).",
    )
    parser.add_argument(
        "--execution-timeout",
        type=float,
        default=TOOL_TIMEOUT_SECONDS,
        help=f"Host-side code execution deadline in seconds; defaults to {TOOL_TIMEOUT_SECONDS:g}.",
    )
    parser.add_argument(
        "--deno-executable",
        help="Host Deno binary for Pyodide or Microsandbox; defaults to 'deno'.",
    )
    parser.add_argument(
        "--deno-dir", type=Path, help="Host Deno cache directory for Pyodide or Microsandbox."
    )
    parser.add_argument(
        "--sandbox-fs",
        choices=("vfs", "real"),
        help=(
            "Pyodide filesystem: private vfs (default) or real paths shared with native tools. "
            "Real exposes the local host for Pyodide, only the VM for Microsandbox."
        ),
    )
    parser.add_argument(
        "--sandbox-network",
        choices=("deny", "deps-only", "allow"),
        help="Deno script network access; defaults to deny. Use deps-only for package downloads.",
    )
    parser.add_argument(
        "--sandbox-commands",
        choices=("deny", "allow"),
        help="Deno script subprocess access; defaults to deny. Explicit tools are not restricted by this flag.",
    )
    parser.add_argument(
        "--microsandbox-image",
        help="Microsandbox guest image; defaults to 'python:3.13-slim'.",
    )
    parser.add_argument(
        "--microsandbox-cpus",
        type=int,
        help="Positive virtual CPU count for the Microsandbox guest; defaults to 1.",
    )
    parser.add_argument(
        "--microsandbox-memory-mb",
        type=int,
        help="Positive guest memory allocation in MiB for Microsandbox; defaults to 1024.",
    )
    parser.add_argument(
        "--microsandbox-network",
        choices=("public", "none"),
        help="Microsandbox guest network policy; defaults to 'public'.",
    )
    parser.add_argument(
        "--microsandbox-workspace",
        type=Path,
        help="Source directory copied to each microVM's private tool workspace.",
    )
    parser.add_argument(
        "--microsandbox-tool-factory",
        help="Importable module:factory returning the microVM's ToolRegistry.",
    )
    parser.add_argument(
        "--microsandbox-env",
        action="append",
        metavar="NAME",
        help="Copy this named environment variable into each microVM. May be repeated.",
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
    if args.startup_timeout is not None and (
        not math.isfinite(args.startup_timeout) or args.startup_timeout <= 0
    ):
        raise ConfigError("--startup-timeout must be a finite positive number of seconds")
    if not math.isfinite(args.execution_timeout) or args.execution_timeout <= 0:
        raise ConfigError("--execution-timeout must be a finite positive number of seconds")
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
    local_python_flags = args.venv_path is not None or args.python is not None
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
    if args.executor == "pyodide" and local_python_flags:
        raise ConfigError(
            "--venv-path and --python configure the local Python executor and cannot be combined with --executor pyodide"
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
        if local_python_flags:
            raise ConfigError(
                "--venv-path and --python configure the local Python executor and cannot be combined with --executor microsandbox"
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
    storage = _storage_from_args(args)
    if args.executor == "microsandbox":
        return Runtime(
            storage=storage
            if storage is not None
            else FileStorage(
                base, layout="flat", allow_runtime_deps=args.dangerously_allow_runtime_deps is True
            )
        )
    providers: list[ToolProvider] = []
    for path in args.tools or ():
        providers.extend(load_tool_providers(path.expanduser().resolve()))
    return Runtime.from_base(
        base,
        storage=storage,
        tools=tuple(providers),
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
    sandbox = Sandbox(
        fs=args.sandbox_fs or "vfs",
        network=args.sandbox_network or "deny",
        commands=args.sandbox_commands or "deny",
    )
    if args.executor == "pyodide":
        from marionette.executors.deno import Pyodide

        return Pyodide(
            deno_executable=args.deno_executable or "deno",
            deno_dir=args.deno_dir,
            sandbox=sandbox,
            startup_timeout=PYODIDE_STARTUP_TIMEOUT
            if args.startup_timeout is None
            else args.startup_timeout,
        )
    if args.executor == "microsandbox":
        from marionette.executors.microsandbox import MicrosandboxPython

        auto_tools = ((args.base or Path.cwd() / ".marionette") / "tools").expanduser().resolve()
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
            startup_timeout=MICROSANDBOX_STARTUP_TIMEOUT
            if args.startup_timeout is None
            else args.startup_timeout,
        )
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
            runtime, executor=executor, execution_timeout=args.execution_timeout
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
