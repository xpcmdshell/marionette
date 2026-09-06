from __future__ import annotations

import argparse
import asyncio
import os
from pathlib import Path
from typing import Any

import uvicorn
from marionette.client import RuntimeClient
from marionette.mcp_server import create_mcp_server, streamable_http_app
from marionette.redis_storage import RedisStorage
from marionette.runtime import Runtime
from marionette.tools import ToolProvider, load_tool_providers


class ConfigError(ValueError):
    pass


def main(argv: list[str] | None = None) -> None:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        asyncio.run(_serve(args))
    except ConfigError as exc:
        parser.exit(2, f"{parser.prog}: error: {exc}\n")
    except Exception as exc:
        parser.exit(1, f"{parser.prog}: error: failed to start Marionette MCP server: {exc}\n")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Expose Marionette through the official MCP SDK.")
    parser.add_argument("--base", type=Path, help="Workspace directory with tools/, workflows/, artifacts/, requirements.txt.")
    parser.add_argument("--redis", help="Redis URL for shared storage.")
    parser.add_argument("--redis-prefix", default="marionette", help="Redis key prefix.")
    parser.add_argument("--workspace-id", default="default", help="Workspace identifier for scoped storage.")
    parser.add_argument(
        "--tools",
        action="append",
        type=Path,
        help="Additional YAML/JSON tool definition directory. May be provided multiple times.",
    )
    parser.add_argument("--executor", choices=("local", "pyodide"), default="local")
    parser.add_argument("--remote-url", help="Hosted SatelliteServer URL; uses RuntimeClient for all operations.")
    parser.add_argument("--auth-token", default=os.environ.get("MARIONETTE_AUTH_TOKEN"), help="Bearer token for a hosted Runtime.")
    parser.add_argument("--venv", choices=("managed", "existing", "ephemeral", "none"), default="managed")
    parser.add_argument("--python", type=Path, help="Python executable for the local worker.")
    parser.add_argument("--startup-timeout", type=float, default=30.0)
    parser.add_argument("--deno-executable", default="deno")
    parser.add_argument("--deno-dir", type=Path)
    parser.add_argument("--transport", choices=("stdio", "http"), default="stdio")
    parser.add_argument("--host", default="127.0.0.1", help="HTTP host when --transport http is used.")
    parser.add_argument("--port", type=int, default=8080, help="HTTP port when --transport http is used.")
    parser.add_argument(
        "--http-auth-token",
        default=os.environ.get("MARIONETTE_MCP_AUTH_TOKEN"),
        help="Bearer token required by the MCP Streamable HTTP endpoint.",
    )
    parser.add_argument("--insecure-local-dev", action="store_true", help="Disable MCP HTTP auth for explicit local development.")
    return parser


def runtime_from_args(args: argparse.Namespace, parser: argparse.ArgumentParser | None = None) -> Runtime | RuntimeClient:
    del parser
    if args.remote_url is not None:
        if args.base is not None or args.redis is not None or args.tools:
            raise ConfigError("--base, --redis, and --tools cannot be used with --remote-url")
        try:
            return RuntimeClient.connect(args.remote_url, token=args.auth_token)
        except ValueError as exc:
            raise ConfigError(str(exc)) from exc

    base = (args.base or Path.cwd() / ".marionette").expanduser().resolve()
    storage = _storage_from_args(args)
    providers: list[ToolProvider] = []
    for path in args.tools or ():
        providers.extend(load_tool_providers(path.expanduser().resolve()))
    return Runtime.from_base(
        base,
        storage=storage,
        tools=tuple(providers),
        allow_runtime_deps=False,
    )


def executor_from_args(args: argparse.Namespace) -> Any:
    if args.executor == "local":
        from marionette.executors.local import LocalPython

        return LocalPython(
            venv=args.venv,
            python=args.python,
            startup_timeout=args.startup_timeout,
        )
    if args.executor == "pyodide":
        from marionette.executors.deno import Pyodide

        return Pyodide(
            deno_executable=args.deno_executable,
            deno_dir=args.deno_dir,
            startup_timeout=max(args.startup_timeout, 120.0),
        )
    raise ConfigError(f"unsupported executor: {args.executor}")


def _storage_from_args(args: argparse.Namespace) -> Any | None:
    if args.redis:
        return RedisStorage(
            url=args.redis,
            prefix=args.redis_prefix,
            workspace_id=args.workspace_id,
            allow_runtime_deps=False,
        )
    return None


def close_runtime_resources(runtime: Any) -> None:
    storage = getattr(runtime, "storage", None)
    close = getattr(storage, "close", None)
    if callable(close):
        close()


async def _serve(args: argparse.Namespace) -> None:
    if args.transport == "http":
        if args.http_auth_token and args.insecure_local_dev:
            raise ConfigError("--http-auth-token and --insecure-local-dev are mutually exclusive")
        if not args.http_auth_token and not args.insecure_local_dev:
            raise ConfigError("MCP HTTP auth token is required unless --insecure-local-dev is set")
    runtime = runtime_from_args(args)
    try:
        if isinstance(runtime, RuntimeClient):
            async with runtime:
                server = create_mcp_server(runtime)
                await _serve_transport(server, args)
            return
        await runtime.start()
        executor = executor_from_args(args)
        server = create_mcp_server(runtime, executor=executor)
        await _serve_transport(server, args)
    finally:
        if isinstance(runtime, Runtime):
            await runtime.close()
            close_runtime_resources(runtime)


async def _serve_transport(server: Any, args: argparse.Namespace) -> None:
    if args.transport == "stdio":
        await serve_stdio(server)
    else:
        await serve_http(server, host=args.host, port=args.port, auth_token=args.http_auth_token)


async def serve_stdio(server: Any) -> None:
    await server.run_stdio_async()


async def serve_http(server: Any, *, host: str, port: int, auth_token: str | None = None) -> None:
    app = streamable_http_app(server, token=auth_token)
    config = uvicorn.Config(app, host=host, port=port, log_level="warning", lifespan="on")
    await uvicorn.Server(config).serve()


if __name__ == "__main__":
    main()
