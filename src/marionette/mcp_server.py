from __future__ import annotations

import hmac
import json
from collections.abc import Sequence
from contextlib import asynccontextmanager
from typing import Any

from mcp.server.fastmcp import Context, FastMCP
from mcp.types import CallToolResult, TextContent

from marionette.agent_tool import (
    TOOL_TIMEOUT_SECONDS,
    AgentSession,
    OutputBudget,
    _validated_timeout,
    agent_instructions,
)
from marionette.client import RuntimeClient
from marionette.guest import decode_wire, encode_wire


class OriginGuardMiddleware:
    """Reject cross-origin browser requests (CSRF / CSWSH protection even in local dev)."""

    def __init__(self, app: Any, allowed_origins: Sequence[str] = ()) -> None:
        if isinstance(allowed_origins, (str, bytes)) or not isinstance(allowed_origins, Sequence):
            raise TypeError("allowed_origins must be a sequence of origin strings")
        self.app = app
        self.allowed_origins = frozenset(str(origin) for origin in allowed_origins)

    async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope.get("type") not in {"http", "websocket"}:
            await self.app(scope, receive, send)
            return
        origins = [
            value.decode("latin-1")
            for key, value in scope.get("headers", [])
            if key.lower() == b"origin"
        ]
        if origins and (len(origins) > 1 or origins[0] not in self.allowed_origins):
            if scope["type"] == "websocket":
                await send({"type": "websocket.close", "code": 4403})
                return
            body = json.dumps(
                {
                    "error": {
                        "kind": "forbidden",
                        "message": "Cross-origin browser requests are not allowed",
                    }
                }
            ).encode()
            await send(
                {
                    "type": "http.response.start",
                    "status": 403,
                    "headers": [(b"content-type", b"application/json")],
                }
            )
            await send({"type": "http.response.body", "body": body})
            return
        await self.app(scope, receive, send)


class BearerAuthMiddleware:
    """Small ASGI boundary for a static deployment bearer token."""

    def __init__(self, app: Any, token: str) -> None:
        if not token:
            raise ValueError("HTTP auth token must not be empty")
        self.app = app
        self.token = token

    async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope.get("type") not in {"http", "websocket"}:
            await self.app(scope, receive, send)
            return
        headers = {key.lower(): value for key, value in scope.get("headers", [])}
        expected = f"Bearer {self.token}".encode()
        provided = headers.get(b"authorization")
        if provided is None or not hmac.compare_digest(provided, expected):
            if scope["type"] == "websocket":
                await send({"type": "websocket.close", "code": 4401})
                return
            body = json.dumps(
                {"error": {"kind": "unauthorized", "message": "Bearer authentication required"}}
            ).encode()
            await send(
                {
                    "type": "http.response.start",
                    "status": 401,
                    "headers": [
                        (b"content-type", b"application/json"),
                        (b"www-authenticate", b"Bearer"),
                    ],
                }
            )
            await send({"type": "http.response.body", "body": body})
            return
        await self.app(scope, receive, send)


def create_mcp_server(
    runtime_or_client: Any,
    *,
    executor: Any | None = None,
    execution_timeout: float = TOOL_TIMEOUT_SECONDS,
    sync_deps: bool = True,
    output_budget: OutputBudget | None = None,
) -> FastMCP:
    """Create an SDK-backed MCP server over an already-open Runtime facade.

    A local Runtime requires an explicit executor; the server never falls back
    to a silent default. A RuntimeClient omits it entirely because the hosted
    satellite selects its own executor.
    """
    execution_timeout = _validated_timeout(execution_timeout)
    if isinstance(runtime_or_client, RuntimeClient):
        if executor is not None:
            raise ValueError(
                "executor cannot be provided with a RuntimeClient; the hosted satellite selects its own executor"
            )
        if not sync_deps:
            raise ValueError(
                "sync_deps cannot be disabled with a RuntimeClient; the hosted satellite controls dependency sync"
            )
    elif executor is None:
        raise ValueError(
            "create_mcp_server requires an explicit executor for a Runtime "
            "(for example executor=LocalPython()); "
            "connect to a hosted satellite with RuntimeClient.connect(...) instead of defaulting to one"
        )

    registered_namespaces: frozenset[str] | None = None

    @asynccontextmanager
    async def lifespan(_server: FastMCP):
        nonlocal registered_namespaces
        if not runtime_or_client.is_running:
            raise RuntimeError("Runtime must be opened before creating an MCP transport")
        execution = AgentSession(
            runtime_or_client,
            executor=executor,
            timeout=execution_timeout,
            sync_deps=sync_deps,
            tool_name="run_code",
            reset_tool_name="reset_session",
            output_budget=output_budget,
        )
        try:
            await execution.start()
            # A hosted runtime reports its namespaces when the session opens.
            # FastMCP shares one tool registry across client connections.
            if registered_namespaces is None:
                _register_workspace_tools(_server, runtime_or_client, execution.namespaces)
                registered_namespaces = execution.namespaces
            elif registered_namespaces != execution.namespaces:
                raise RuntimeError("Runtime namespaces changed. Restart the MCP server.")
            yield {"execution": execution}
        finally:
            await execution.close()

    server = FastMCP(
        "marionette",
        instructions=(
            "Marionette provides persistent Python execution with top-level await "
            "and host tools. Start with run_code. "
            "For namespaces and usage examples, read the marionette_getting_started "
            "MCP resource (marionette://docs/getting-started)."
        ),
        lifespan=lifespan,
    )
    _register_session_tools(server)
    if not isinstance(runtime_or_client, RuntimeClient):
        registered_namespaces = runtime_or_client.namespaces
        if output_budget is not None:
            output_budget._validate_namespaces(registered_namespaces)
        _register_workspace_tools(server, runtime_or_client, registered_namespaces)
    return server


def _register_workspace_tools(
    server: FastMCP, runtime_or_client: Any, namespaces: frozenset[str]
) -> None:
    if "workflows" in namespaces:
        _register_workflow_tools(server, runtime_or_client)
    if "artifacts" in namespaces:
        _register_artifact_tools(server, runtime_or_client)
    if "deps" in namespaces:
        _register_dependency_tools(server, runtime_or_client)

    @server.resource(
        "marionette://docs/getting-started",
        name="marionette_getting_started",
        description="Python execution, available namespaces, and usage examples.",
        mime_type="text/markdown",
    )
    def getting_started() -> str:
        return agent_instructions(
            tool_name="run_code", reset_tool_name="reset_session", namespaces=namespaces
        )


def _register_session_tools(server: FastMCP) -> None:
    @server.tool(
        name="run_code",
        description=(
            "Execute Python in a persistent session with top-level await. "
            "For namespaces and usage examples, read the marionette_getting_started "
            "MCP resource (marionette://docs/getting-started)."
        ),
    )
    async def run_code(context: Context, code: str) -> CallToolResult:
        execution: AgentSession = context.request_context.lifespan_context["execution"]
        payload = encode_wire(await execution.execution_tool(code=code))
        return CallToolResult(
            content=[TextContent(type="text", text=json.dumps(payload, separators=(",", ":")))],
            structuredContent=payload,
            isError=payload["status"] != "ok",
        )

    @server.tool(
        name="reset_session",
        description=(
            "Close the current Python interpreter and start a fresh session, including after a timeout. "
            "Variables and imports are lost. "
            "Waits for any active run to finish. Does not retry prior code."
        ),
    )
    async def reset_session(context: Context) -> dict[str, str]:
        execution: AgentSession = context.request_context.lifespan_context["execution"]
        await execution.reset()
        return {"status": "ok"}

    @server.tool(
        name="list_tools", description="List tool namespaces and callables in the current session."
    )
    async def list_tools(context: Context) -> list[dict[str, Any]]:
        execution: AgentSession = context.request_context.lifespan_context["execution"]
        return encode_wire(await execution.tools.list())

    @server.tool(name="search_tools", description="Search the current session's tools by query.")
    async def search_tools(query: str, context: Context, limit: int = 10) -> list[dict[str, Any]]:
        execution: AgentSession = context.request_context.lifespan_context["execution"]
        return encode_wire(await execution.tools.search(query, limit=limit))

    @server.tool(
        name="call_tool", description="Call a tool on the current session's execution host."
    )
    async def call_tool(
        name: str, context: Context, arguments: dict[str, Any] | None = None
    ) -> Any:
        execution: AgentSession = context.request_context.lifespan_context["execution"]
        return encode_wire(await execution.tools.call(name, decode_wire(arguments)))


def _register_workflow_tools(server: FastMCP, runtime_or_client: Any) -> None:
    @server.tool(name="list_workflows", description="List persisted workflows.")
    async def list_workflows() -> list[dict[str, Any]]:
        return encode_wire(await runtime_or_client.workflows.list())

    @server.tool(name="search_workflows", description="Search persisted workflows.")
    async def search_workflows(query: str, limit: int = 5) -> list[dict[str, Any]]:
        return encode_wire(await runtime_or_client.workflows.search(query, limit=limit))

    @server.tool(name="get_workflow", description="Get one persisted workflow.")
    async def get_workflow(name: str) -> dict[str, Any] | None:
        return encode_wire(await runtime_or_client.workflows.get(name))

    @server.tool(name="create_workflow", description="Create a persisted workflow.")
    async def create_workflow(
        name: str,
        source: str,
        description: str = "",
        tags: list[str] | None = None,
    ) -> dict[str, Any]:
        return encode_wire(
            await runtime_or_client.workflows.create(
                name, source, description=description, tags=tags or ()
            )
        )

    @server.tool(name="update_workflow", description="Update a persisted workflow.")
    async def update_workflow(
        name: str,
        source: str | None = None,
        description: str | None = None,
        tags: list[str] | None = None,
        expected_version: int | None = None,
    ) -> dict[str, Any]:
        return encode_wire(
            await runtime_or_client.workflows.update(
                name,
                source=source,
                description=description,
                tags=tags,
                expected_version=expected_version,
            )
        )

    @server.tool(name="history_workflow", description="List workflow revisions.")
    async def history_workflow(name: str) -> list[dict[str, Any]]:
        return encode_wire(await runtime_or_client.workflows.history(name))

    @server.tool(name="export_workflow", description="Export a workflow record.")
    async def export_workflow(name: str, version: int | None = None) -> dict[str, Any]:
        return encode_wire(await runtime_or_client.workflows.export(name, version=version))

    @server.tool(name="import_workflow", description="Import a workflow record.")
    async def import_workflow(record: dict[str, Any], overwrite: bool = False) -> dict[str, Any]:
        return encode_wire(
            await runtime_or_client.workflows.import_workflow(record, overwrite=overwrite)
        )

    @server.tool(name="delete_workflow", description="Delete a persisted workflow.")
    async def delete_workflow(name: str) -> bool:
        return encode_wire(await runtime_or_client.workflows.delete(name))


def _register_artifact_tools(server: FastMCP, runtime_or_client: Any) -> None:
    @server.tool(name="list_artifacts", description="List stored artifacts.")
    async def list_artifacts() -> list[dict[str, Any]]:
        return encode_wire(await runtime_or_client.artifacts.list())

    @server.tool(
        name="search_artifacts",
        description="Match artifact names with Python glob patterns (case-sensitive, / separates paths, ** includes nested paths and hidden names). Returns metadata in name order. Example: reports/**/*.pdf.",
    )
    async def search_artifacts(
        pattern: str = "**",
        prefix: str | None = None,
        metadata: dict[str, Any] | None = None,
        limit: int | None = None,
    ) -> list[dict[str, Any]]:
        return encode_wire(
            await runtime_or_client.artifacts.search(
                pattern, prefix=prefix, metadata=metadata, limit=limit
            )
        )

    @server.tool(name="get_artifact", description="Get artifact metadata.")
    async def get_artifact(name: str) -> dict[str, Any] | None:
        return encode_wire(await runtime_or_client.artifacts.get(name))

    @server.tool(name="load_artifact", description="Load artifact data.")
    async def load_artifact(name: str) -> Any:
        return encode_wire(await runtime_or_client.artifacts.load(name))

    @server.tool(name="save_artifact", description="Save artifact data.")
    async def save_artifact(
        name: str,
        data: Any,
        description: str = "",
        metadata: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        return encode_wire(
            await runtime_or_client.artifacts.save(
                name, decode_wire(data), description=description, metadata=metadata
            )
        )

    @server.tool(name="export_artifact", description="Export an artifact record.")
    async def export_artifact(name: str) -> dict[str, Any]:
        return encode_wire(await runtime_or_client.artifacts.export(name))

    @server.tool(name="import_artifact", description="Import an artifact record.")
    async def import_artifact(record: dict[str, Any], overwrite: bool = False) -> dict[str, Any]:
        return encode_wire(
            await runtime_or_client.artifacts.import_artifact(
                decode_wire(record), overwrite=overwrite
            )
        )

    @server.tool(name="delete_artifact", description="Delete an artifact.")
    async def delete_artifact(name: str) -> None:
        await runtime_or_client.artifacts.delete(name)


def _register_dependency_tools(server: FastMCP, runtime_or_client: Any) -> None:
    @server.tool(name="list_deps", description="List configured runtime dependencies.")
    async def list_deps() -> list[str]:
        return encode_wire(await runtime_or_client.deps.list())

    @server.tool(name="status_deps", description="Report dependency configuration status.")
    async def status_deps() -> dict[str, Any]:
        return encode_wire(await runtime_or_client.deps.status())

    @server.tool(name="add_dep", description="Add a dependency to runtime configuration.")
    async def add_dep(package: str) -> str:
        return encode_wire(await runtime_or_client.deps.add(package))

    @server.tool(name="remove_dep", description="Remove a dependency from runtime configuration.")
    async def remove_dep(package: str) -> dict[str, Any]:
        return encode_wire(await runtime_or_client.deps.remove(package))


def streamable_http_app(
    server: FastMCP, *, token: str | None = None, allowed_origins: Sequence[str] = ()
) -> Any:
    """Return the official FastMCP Streamable HTTP ASGI app, with Origin and optional Bearer guards."""

    app = server.streamable_http_app()
    if token is not None:
        app = BearerAuthMiddleware(app, token)
    return OriginGuardMiddleware(app, allowed_origins=allowed_origins)
