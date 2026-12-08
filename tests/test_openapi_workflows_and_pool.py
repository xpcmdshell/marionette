from __future__ import annotations

import asyncio
import json
import os
import socket
import subprocess
import sys
import threading
import time
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Annotated, Any

import pytest
from pydantic import BaseModel, Field

from marionette import (
    HTTPToolProvider,
    LayeredWorkflowStore,
    LocalPython,
    PolicyDecision,
    Runtime,
    RuntimeClient,
    SatelliteServer,
    SessionPool,
    ToolConfig,
    policy_middleware,
    tool,
)
from marionette.tools import ToolContext, ToolRequest
from marionette.workflows import FileWorkflowStore, Workflow, WorkflowLibrary


class _OpenAPIBillingServer:
    """Real HTTP server serving an OpenAPI 3.0 spec plus live GET/POST/DELETE endpoints."""

    def __init__(self) -> None:
        self._server: ThreadingHTTPServer | None = None
        self._thread: threading.Thread | None = None
        self.invoices: dict[str, dict[str, Any]] = {
            "inv-1": {"id": "inv-1", "customer": "acme", "amount": 1500, "currency": "usd"}
        }

    @property
    def url(self) -> str:
        assert self._server is not None
        host, port = self._server.server_address
        return f"http://{host}:{port}"

    def spec(self) -> dict[str, Any]:
        return {
            "openapi": "3.0.3",
            "info": {"title": "Billing API", "version": "1.0.0"},
            "servers": [{"url": self.url}],
            "components": {
                "parameters": {
                    "InvoiceId": {
                        "name": "invoice_id",
                        "in": "path",
                        "required": True,
                        "schema": {"type": "string"},
                        "description": "Invoice identifier",
                    }
                },
                "schemas": {
                    "CreateInvoice": {
                        "type": "object",
                        "required": ["customer", "amount"],
                        "properties": {
                            "customer": {"type": "string"},
                            "amount": {"type": "integer"},
                            "node": {"$ref": "#/components/schemas/CyclicNode"},
                        },
                    },
                    "CyclicNode": {
                        "type": "object",
                        "properties": {
                            "label": {"type": "string"},
                            "next": {"$ref": "#/components/schemas/CyclicNode"},
                        },
                    },
                },
            },
            "paths": {
                "/invoices/{invoice_id}": {
                    "parameters": [{"$ref": "#/components/parameters/InvoiceId"}],
                    "get": {
                        "operationId": "getInvoice",
                        "summary": "Fetch one invoice by ID",
                        "parameters": [
                            {
                                "name": "expand",
                                "in": "query",
                                "required": False,
                                "schema": {"type": "string"},
                            }
                        ],
                        "responses": {"200": {"description": "OK"}},
                    },
                    "delete": {
                        "operationId": "deleteInvoice",
                        "summary": "Delete an invoice",
                        "responses": {"204": {"description": "Deleted"}},
                    },
                },
                "/invoices": {
                    "post": {
                        "operationId": "createInvoice",
                        "summary": "Create a new invoice",
                        "requestBody": {
                            "required": True,
                            "content": {
                                "application/json": {
                                    "schema": {"$ref": "#/components/schemas/CreateInvoice"}
                                }
                            },
                        },
                        "responses": {"201": {"description": "Created"}},
                    }
                },
            },
        }

    def start(self) -> None:
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                if self.path == "/openapi.json":
                    self._send_json(HTTPStatus.OK, outer.spec())
                    return
                if self.headers.get("Authorization") != "Bearer billing-secret":
                    self.send_response(HTTPStatus.UNAUTHORIZED)
                    self.end_headers()
                    return
                path, _, query = self.path.partition("?")
                if path.startswith("/invoices/"):
                    invoice_id = path.removeprefix("/invoices/")
                    record = outer.invoices.get(invoice_id)
                    if record is None:
                        self.send_response(HTTPStatus.NOT_FOUND)
                        self.end_headers()
                        return
                    self._send_json(HTTPStatus.OK, {**record, "query": query})
                    return
                self.send_response(HTTPStatus.NOT_FOUND)
                self.end_headers()

            def do_POST(self) -> None:
                if self.headers.get("Authorization") != "Bearer billing-secret":
                    self.send_response(HTTPStatus.UNAUTHORIZED)
                    self.end_headers()
                    return
                if self.path == "/invoices":
                    length = int(self.headers.get("Content-Length", "0"))
                    body = json.loads(self.rfile.read(length).decode("utf-8"))
                    invoice_id = f"inv-{len(outer.invoices) + 1}"
                    record = {
                        "id": invoice_id,
                        "customer": body["customer"],
                        "amount": body["amount"],
                    }
                    outer.invoices[invoice_id] = record
                    self._send_json(HTTPStatus.CREATED, record)
                    return
                self.send_response(HTTPStatus.NOT_FOUND)
                self.end_headers()

            def _send_json(self, status: HTTPStatus, payload: dict[str, Any]) -> None:
                data = json.dumps(payload).encode("utf-8")
                self.send_response(status)
                self.send_header("content-type", "application/json")
                self.send_header("content-length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def log_message(self, format: str, *args: object) -> None:
                del format, args

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()

    def close(self) -> None:
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()
            self._server = None
        if self._thread is not None:
            self._thread.join(timeout=5)
            self._thread = None


@pytest.mark.asyncio
async def test_http_tool_provider_from_openapi_filters_resolves_refs_and_calls_live_api(
    tmp_path: Path,
) -> None:
    server = _OpenAPIBillingServer()
    server.start()
    try:
        # Fail-safe: bare from_openapi without include/read_only/allow_all must fail closed.
        with pytest.raises(ValueError, match="include|read_only|allow_all"):
            HTTPToolProvider.from_openapi("billing", f"{server.url}/openapi.json")

        # read_only=True exposes only GET operations.
        readonly_provider = HTTPToolProvider.from_openapi(
            "billing_ro",
            f"{server.url}/openapi.json",
            read_only=True,
        )
        assert list(readonly_provider.endpoints) == ["getInvoice"]
        await readonly_provider.close()

        # Filtered include + cyclic $ref resolution + per-session dynamic auth.
        billing = HTTPToolProvider.from_openapi(
            "billing",
            f"{server.url}/openapi.json",
            include=["GET /invoices/*", "POST /invoices"],
            exclude=["DELETE *"],
            auth=lambda _req, _ctx: {"Authorization": "Bearer billing-secret"},
        )
        assert sorted(billing.endpoints) == ["createInvoice", "getInvoice"]

        async with Runtime(tools=ToolConfig.local(billing)) as runtime:
            async with runtime.session(
                executor=LocalPython(workdir=tmp_path / "work", python=sys.executable)
            ) as session:
                result = (
                    (
                        await session.run(
                            """
existing = await tools.billing.getInvoice(invoice_id="inv-1", expand="lines")
created = await tools.billing.createInvoice(customer="globex", amount=2400)
fetched = await tools.billing.getInvoice(invoice_id=created["id"])
{"existing": existing, "created": created, "fetched": fetched}
"""
                        )
                    )
                    .raise_for_status()
                    .value
                )
    finally:
        server.close()

    assert result["existing"]["customer"] == "acme"
    assert result["existing"]["query"] == "expand=lines"
    assert result["created"] == {"id": "inv-2", "customer": "globex", "amount": 2400}
    assert result["fetched"]["amount"] == 2400


class _RefundInput(BaseModel):
    charge_id: str = Field(description="Stripe charge identifier")
    amount_cents: int = Field(gt=0, description="Refund amount in cents")


@pytest.mark.asyncio
async def test_annotated_and_pydantic_parameter_docs_surface_in_tool_discovery(
    tmp_path: Path,
) -> None:
    @tool("billing")
    async def refund(
        customer_id: Annotated[str, "Customer account ID"],
        payload: _RefundInput,
        dry_run: Annotated[bool, Field(description="Preview without charging")] = False,
    ) -> dict[str, Any]:
        """Issue a customer refund."""
        return {"customer_id": customer_id, "payload": payload, "dry_run": dry_run}

    @tool("billing")
    async def ping(name: str) -> str:
        """Simple tool with no rich annotations."""
        return name

    async with Runtime(tools=ToolConfig.local([refund, ping])) as runtime:
        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "work", python=sys.executable)
        ) as session:
            groups = await session.tools.list()
            callables = {item["name"]: item for item in groups[0]["callables"]}

            refund_docs = callables["refund"]["parameter_docs"]
            assert refund_docs["customer_id"]["description"] == "Customer account ID"
            assert refund_docs["dry_run"]["description"] == "Preview without charging"
            assert "properties" in refund_docs["payload"]["schema"]
            assert "charge_id" in refund_docs["payload"]["schema"]["properties"]

            # Tools without Annotated/Pydantic metadata omit parameter_docs cleanly.
            assert "parameter_docs" not in callables["ping"]


@pytest.mark.asyncio
async def test_layered_workflow_store_protects_approved_workflows_and_deterministic_invoke(
    tmp_path: Path,
) -> None:
    approved_store = FileWorkflowStore(tmp_path / "approved")
    draft_store = FileWorkflowStore(tmp_path / "drafts")
    approved_store.save(
        Workflow.from_source(
            name="release_check",
            source='''"""Approved release check."""

async def run(service: str, label: str = "prod") -> dict:
    return {"service": service, "label": label, "tier": "approved"}
''',
            tags=["ops"],
        )
    )

    layered = LayeredWorkflowStore(base=approved_store, overlay=draft_store)
    library = WorkflowLibrary(store=layered)

    async with Runtime(workflows=library) as runtime:
        # Agent can create/update/delete drafts in overlay, but cannot tamper with approved base.
        await runtime.workflows.create(
            name="scratch_report",
            source="async def run(x: int) -> int:\n    return x * 2\n",
        )
        listed = {item["name"]: item for item in await runtime.workflows.list()}
        assert listed["release_check"]["provenance"]["tier"] == "approved"
        assert listed["release_check"]["provenance"]["read_only"] is True
        assert listed["scratch_report"]["provenance"]["tier"] == "draft"
        assert listed["scratch_report"]["provenance"]["read_only"] is False

        with pytest.raises(PermissionError, match="read-only"):
            await runtime.workflows.update(
                "release_check",
                source="async def run(service: str) -> str:\n    return 'hijacked'\n",
            )
        with pytest.raises(PermissionError, match="read-only"):
            await runtime.workflows.delete("release_check")

        # Deterministic non-LLM invocation on local Session (including special characters).
        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "work", python=sys.executable)
        ) as session:
            local_res = (
                await session.invoke_workflow(
                    "release_check",
                    service="checkout",
                    label="canary'\"\\n$(whoami)",
                )
            ).raise_for_status()
            assert local_res.value == {
                "service": "checkout",
                "label": "canary'\"\\n$(whoami)",
                "tier": "approved",
            }

            # Deleting draft succeeds without touching approved base.
            await runtime.workflows.delete("scratch_report")
            assert await runtime.workflows.get("scratch_report") is None
            assert await runtime.workflows.get("release_check") is not None

        # Also works identically on RemoteSession over SatelliteServer.
        satellite = SatelliteServer(
            runtime,
            executor_factory=lambda: LocalPython(
                workdir=tmp_path / "sat-work", python=sys.executable
            ),
            auth_token="wf-token",
            host="127.0.0.1",
            port=0,
        )
        await satellite.start()
        try:
            async with RuntimeClient.connect(satellite.url, token="wf-token") as client:
                async with client.session() as rsession:
                    remote_res = (
                        await rsession.invoke_workflow("release_check", service="search")
                    ).raise_for_status()
                    assert remote_res.value == {
                        "service": "search",
                        "label": "prod",
                        "tier": "approved",
                    }
        finally:
            await satellite.close()


@pytest.mark.asyncio
async def test_session_pool_prewarms_pristine_sessions_binds_context_and_destroys_on_exit(
    tmp_path: Path,
) -> None:
    seen_users: list[str] = []

    @tool("audit")
    async def whoami() -> str:
        return "ok"

    def record_user(request: ToolRequest, context: ToolContext) -> PolicyDecision:
        del request
        seen_users.append(str(context.metadata.get("user_id")))
        return PolicyDecision.allow(rule_id="ok", reason="allowed")

    created_count = 0

    def make_executor() -> LocalPython:
        nonlocal created_count
        created_count += 1
        return LocalPython(workdir=tmp_path / f"pool-work-{created_count}", python=sys.executable)

    async with Runtime(
        tools=ToolConfig.local([whoami], middleware=[policy_middleware(record_user)])
    ) as runtime:
        async with runtime.session_pool(
            executor_factory=make_executor,
            min_warm=2,
            max_warm=2,
        ) as pool:
            assert isinstance(pool, SessionPool)
            assert pool.warm_count == 2

            # Alice claims a warm pristine session, sets a global, and uses her bound context.
            async with pool.acquire(context={"user_id": "alice"}) as alice:
                assert alice.context["user_id"] == "alice"
                alice_out = (
                    await alice.run('secret_global = "alice-only"\nawait tools.audit.whoami()')
                ).raise_for_status()
                assert alice_out.value == "ok"

                # Re-binding context after execution must fail closed.
                with pytest.raises(RuntimeError, match="executed|bound"):
                    await alice.bind_context({"user_id": "eve"})

            # Session is destroyed on exit (never returned dirty to the pool).
            assert not alice.is_running

            # Bob claims the next pristine session: clean globals + Bob's context!
            async with pool.acquire(context={"user_id": "bob"}) as bob:
                bob_out = (
                    await bob.run(
                        '{"leaked": "secret_global" in globals(), "call": await tools.audit.whoami()}'
                    )
                ).raise_for_status()
                assert bob_out.value == {"leaked": False, "call": "ok"}

            # Allow background refill task a moment, then verify pool.close() reclaims all idle sessions.
            await asyncio.sleep(0.05)

        assert pool.warm_count == 0
        assert len(runtime._sessions) == 0

    assert seen_users == ["alice", "bob"]


@pytest.mark.asyncio
async def test_session_pool_start_cancellation_and_idle_ttl_leave_zero_leaks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # 1. Cancelling start() mid-prewarm must close every already-opened session and mark pool closed.
    opened = asyncio.Event()
    proceed = asyncio.Event()
    calls = 0

    async with Runtime() as runtime:

        def slow_second_executor() -> LocalPython:
            nonlocal calls
            calls += 1
            return LocalPython(workdir=tmp_path / f"cancel-work-{calls}", python=sys.executable)

        pool = runtime.session_pool(
            executor_factory=slow_second_executor,
            min_warm=2,
            max_warm=2,
        )
        orig_create = pool._create_pristine

        first_claimed = False

        async def gated_create(*args: Any, **kwargs: Any) -> Any:
            nonlocal first_claimed
            if not first_claimed:
                first_claimed = True
                session = await orig_create(*args, **kwargs)
                opened.set()
                return session
            await proceed.wait()
            return await orig_create(*args, **kwargs)

        monkeypatch.setattr(pool, "_create_pristine", gated_create)
        start_task = asyncio.create_task(pool.start())
        await opened.wait()
        await asyncio.sleep(0.02)
        start_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await start_task

        assert not pool.is_running
        assert pool.warm_count == 0
        assert len(runtime._sessions) == 0

        # 2. Invalid acquire() arguments fail before popping, and expired idle sessions are pruned.
        async with runtime.session_pool(
            executor_factory=lambda: LocalPython(
                workdir=tmp_path / "ttl-work", python=sys.executable
            ),
            min_warm=1,
            max_warm=1,
            idle_ttl=0.05,
        ) as ttl_pool:
            with pytest.raises(ValueError, match="timeout"):
                async with ttl_pool.acquire(timeout=-5):
                    pass
            assert ttl_pool.warm_count == 1

            await asyncio.sleep(0.08)
            async with ttl_pool.acquire() as fresh:
                assert (await fresh.run("3 * 7")).raise_for_status().value == 21
        assert len(runtime._sessions) == 0


@pytest.mark.asyncio
async def test_openapi_wire_names_keywords_collisions_and_callable_parameter_docs(
    tmp_path: Path,
) -> None:
    spec = {
        "openapi": "3.0.3",
        "info": {"title": "Edge Case API", "version": "1.0.0"},
        "servers": [{"url": "http://127.0.0.1:9"}],
        "paths": {
            "/items/{item-id}": {
                "post": {
                    "operationId": "list",
                    "parameters": [
                        {"name": "item-id", "in": "path", "required": True},
                        {"name": "page-size", "in": "query", "required": False},
                        {"name": "from", "in": "query", "required": False},
                    ],
                    "requestBody": {
                        "required": False,
                        "content": {
                            "application/json": {
                                "schema": {
                                    "type": "object",
                                    "required": ["from", "item-id"],
                                    "properties": {
                                        "from": {"type": "string"},
                                        "item-id": {"type": "string"},
                                    },
                                }
                            }
                        },
                    },
                }
            }
        },
    }
    provider = HTTPToolProvider.from_openapi("items", spec, allow_all=True)
    # Reserved method name 'list' is sanitized to 'list_'; optional requestBody stays optional.
    assert list(provider.endpoints) == ["list_"]
    endpoint = provider.endpoints["list_"]
    assert endpoint.path == "/items/{item_id}"
    assert endpoint.param_config["page_size"] == {"in": "query", "name": "page-size"}
    assert endpoint.param_config["from_"] == {"in": "query", "name": "from"}
    assert endpoint.param_config["body_from"] == {"in": "body", "name": "from"}
    assert endpoint.param_config["body_item_id"] == {"in": "body", "name": "item-id"}
    assert endpoint.required == ("item_id",)

    # ToolRegistry manifest validation accepts all normalized names cleanly.
    async with Runtime(tools=ToolConfig.local(provider)) as runtime:
        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "work", python=sys.executable)
        ) as session:
            discovered = await session.tools.list()
            assert discovered[0]["callables"][0]["name"] == "list_"

    # Callable instance with stringified Annotated hint still extracts parameter_docs.
    class _CallableTool:
        def __call__(self, customer: Annotated[str, "Callable customer ID"]) -> str:
            return customer

    from marionette.tools.providers import _extract_parameter_docs

    docs = _extract_parameter_docs(_CallableTool(), ("customer",))
    assert docs == {"customer": {"description": "Callable customer ID"}}

    # Swagger 2.0 and relative servers[0].url on non-URL specs fail closed with clear messages.
    with pytest.raises(ValueError, match="Swagger 2.0"):
        HTTPToolProvider.from_openapi("legacy", {"swagger": "2.0", "paths": {}}, allow_all=True)
    with pytest.raises(ValueError, match="relative"):
        HTTPToolProvider.from_openapi(
            "rel",
            {"openapi": "3.0.3", "servers": [{"url": "/api/v3"}], "paths": {}},
            allow_all=True,
        )


@pytest.mark.asyncio
@pytest.mark.skipif(
    os.environ.get("MARIONETTE_RUN_NETWORK_E2E") != "1",
    reason="Set MARIONETTE_RUN_NETWORK_E2E=1 to exercise live public OpenAPI specs",
)
async def test_openapi_live_petstore3_resolves_relative_server_url_and_executes(
    tmp_path: Path,
) -> None:
    # Petstore3 defines relative servers: [{"url": "/api/v3"}] — must resolve automatically!
    petstore = HTTPToolProvider.from_openapi(
        "petstore",
        "https://petstore3.swagger.io/api/v3/openapi.json",
        include=["GET /pet/findByStatus"],
        timeout=30.0,
    )
    assert petstore.base_url == "https://petstore3.swagger.io/api/v3"

    async with Runtime(tools=ToolConfig.local(petstore)) as runtime:
        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "work", python=sys.executable)
        ) as session:
            result = (
                (
                    await session.run(
                        'pets = await tools.petstore.findPetsByStatus(status="available")\n'
                        '{"is_list": isinstance(pets, list), "count": len(pets)}'
                    )
                )
                .raise_for_status()
                .value
            )
    assert result["is_list"] is True
    assert result["count"] > 0


@pytest.mark.asyncio
async def test_marionette_mcp_config_http_transport_binary_end_to_end(tmp_path: Path) -> None:
    from mcp import ClientSession
    from mcp.client.streamable_http import streamablehttp_client

    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]

    manifest = tmp_path / "marionette.toml"
    manifest.write_text(
        f"""
[workspace]
storage = "file"
path = "./state"

[executor]
type = "local"
python = "{sys.executable}"

[deps]
sync_on_start = false

[policy]
audit_jsonl = "./state/audit.jsonl"

[[policy.rules]]
action = "artifacts.delete"
effect = "deny"
rule_id = "http-mcp-no-delete"
reason = "Blocked via manifest over HTTP MCP"

[output_budget]
max_value_bytes = 150
artifact_prefix = "_http_spilled"
""".lstrip(),
        encoding="utf-8",
    )

    process = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "marionette.cli.mcp",
            "--config",
            str(manifest),
            "--transport",
            "http",
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--http-auth-token",
            "mcp-http-secret",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    try:
        for _ in range(50):
            with socket.socket() as sock:
                if sock.connect_ex(("127.0.0.1", port)) == 0:
                    break
            time.sleep(0.1)

        async with streamablehttp_client(
            f"http://127.0.0.1:{port}/mcp",
            headers={"Authorization": "Bearer mcp-http-secret"},
        ) as (read, write, _):
            async with ClientSession(read, write) as client:
                await client.initialize()
                res = await client.call_tool(
                    "run_code", {"code": '[{"k": i, "v": "z" * 20} for i in range(20)]'}
                )
                assert not res.isError
                assert res.structuredContent is not None
                artifact = res.structuredContent["spilled"]["value"]["artifact"]
                reloaded = await client.call_tool(
                    "run_code", {"code": f"len(await artifacts.load({artifact!r}))"}
                )
                assert not reloaded.isError
                assert reloaded.structuredContent is not None
                assert reloaded.structuredContent["value"] == 20

                denied = await client.call_tool(
                    "run_code", {"code": f"await artifacts.delete({artifact!r})"}
                )
                assert denied.isError
                assert denied.structuredContent is not None
                assert "http-mcp-no-delete" in denied.structuredContent["error"]["message"]
    finally:
        process.terminate()
        process.wait(timeout=10)
