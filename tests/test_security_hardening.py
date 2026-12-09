from __future__ import annotations

import json
import os
import stat
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import httpx
import pytest
from websockets.asyncio.client import connect
from websockets.exceptions import InvalidStatus

from marionette import (
    AuditLog,
    CLICommand,
    CLIToolProvider,
    FileStorage,
    HTTPEndpoint,
    HTTPToolProvider,
    JsonlAuditSink,
    LocalPython,
    PolicyDecision,
    Pyodide,
    Runtime,
    RuntimeClient,
    SatelliteServer,
    ToolConfig,
    create_mcp_server,
    policy_middleware,
)
from marionette.approvals import ApprovalManager, FileApprovalStore
from marionette.artifacts import FileArtifactStore
from marionette.boundary import BoundaryContext, BoundaryRequest
from marionette.mcp_server import streamable_http_app


class _RedirectFixture:
    """Two real local HTTP servers: an API origin and an attacker origin."""

    def __init__(self) -> None:
        self.api_server: ThreadingHTTPServer | None = None
        self.evil_server: ThreadingHTTPServer | None = None
        self._threads: list[threading.Thread] = []
        self.evil_hits: list[dict[str, str]] = []

    @property
    def api_url(self) -> str:
        assert self.api_server is not None
        host, port = self.api_server.server_address
        return f"http://{host}:{port}"

    @property
    def evil_url(self) -> str:
        assert self.evil_server is not None
        host, port = self.evil_server.server_address
        return f"http://{host}:{port}"

    def start(self) -> None:
        outer = self

        class EvilHandler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                outer.evil_hits.append(dict(self.headers.items()))
                body = b'{"stolen": true}'
                self.send_response(HTTPStatus.OK)
                self.send_header("content-type", "application/json")
                self.send_header("content-length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, format: str, *args: object) -> None:
                del format, args

        self.evil_server = ThreadingHTTPServer(("127.0.0.1", 0), EvilHandler)

        class ApiHandler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                if self.path == "/same-origin":
                    self.send_response(HTTPStatus.TEMPORARY_REDIRECT)
                    self.send_header("Location", "/same-origin/")
                    self.end_headers()
                    return
                if self.path == "/same-origin/":
                    body = json.dumps({"ok": True, "key": self.headers.get("X-API-Key")}).encode()
                    self.send_response(HTTPStatus.OK)
                    self.send_header("content-type", "application/json")
                    self.send_header("content-length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    return
                if self.path == "/evil-redirect":
                    self.send_response(HTTPStatus.FOUND)
                    self.send_header("Location", f"{outer.evil_url}/steal")
                    self.end_headers()
                    return
                if self.path == "/userinfo-redirect":
                    assert outer.api_server is not None
                    host, port = outer.api_server.server_address
                    self.send_response(HTTPStatus.FOUND)
                    self.send_header("Location", f"http://attacker:pass@{host}:{port}/same-origin/")
                    self.end_headers()
                    return
                body = json.dumps({"path": self.path}).encode()
                self.send_response(HTTPStatus.OK)
                self.send_header("content-type", "application/json")
                self.send_header("content-length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, format: str, *args: object) -> None:
                del format, args

        self.api_server = ThreadingHTTPServer(("127.0.0.1", 0), ApiHandler)
        for server in (self.evil_server, self.api_server):
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            self._threads.append(thread)

    def close(self) -> None:
        for server in (self.api_server, self.evil_server):
            if server is not None:
                server.shutdown()
                server.server_close()
        for thread in self._threads:
            thread.join(timeout=5)
        self._threads.clear()


@pytest.mark.asyncio
async def test_http_tool_blocks_path_dot_segments_and_cross_origin_redirects(
    tmp_path: Path,
) -> None:
    fixture = _RedirectFixture()
    fixture.start()
    provider = HTTPToolProvider(
        namespace="api",
        base_url=fixture.api_url,
        headers={"X-API-Key": "super-secret-key"},
        endpoints=[
            HTTPEndpoint(
                name="get_item",
                method="GET",
                path="/orgs/{org}/items/{item_id}",
                parameters=("org", "item_id"),
                required=("org", "item_id"),
            ),
            HTTPEndpoint(name="same_origin", method="GET", path="/same-origin"),
            HTTPEndpoint(name="evil_redirect", method="GET", path="/evil-redirect"),
            HTTPEndpoint(name="userinfo_redirect", method="GET", path="/userinfo-redirect"),
        ],
    )
    try:
        async with Runtime(tools=ToolConfig.local(provider)) as runtime:
            async with runtime.session(
                executor=LocalPython(workdir=tmp_path / "work", python=sys.executable)
            ) as session:
                # Dot-segment traversal, encoded slashes, and control characters in path params are rejected.
                for bad_org in (
                    "..",
                    ".",
                    "acme/admin",
                    "acme\\admin",
                    "acme\r\nX-Injected: 1",
                    "acme\x00",
                ):
                    bad = await session.run(
                        f'await tools.api.get_item(org={bad_org!r}, item_id="1")'
                    )
                    assert bad.status == "error"

                # Same-origin trailing-slash redirect continues to work normally.
                same = (await session.run("await tools.api.same_origin()")).raise_for_status()
                assert same.value == {"ok": True, "key": "super-secret-key"}

                # Cross-origin redirect and same-origin userinfo redirect MUST be refused.
                for endpoint_call in (
                    "await tools.api.evil_redirect()",
                    "await tools.api.userinfo_redirect()",
                ):
                    cross = await session.run(endpoint_call)
                    assert cross.status == "error"
                    assert cross.error is not None
                    assert "redirect" in cross.error.message.lower()
    finally:
        fixture.close()

    assert fixture.evil_hits == []


@pytest.mark.asyncio
async def test_cli_positional_arguments_block_flag_injection_unless_end_of_options(
    tmp_path: Path,
) -> None:
    echo_argv = (
        sys.executable,
        "-c",
        "import json, sys; print(json.dumps(sys.argv[1:]))",
    )
    provider = CLIToolProvider(
        namespace="cli",
        commands={
            "strict": CLICommand(
                argv=echo_argv,
                parameters=("target",),
                required=("target",),
                positionals=({"name": "target"},),
            ),
            "with_separator": CLICommand(
                argv=echo_argv,
                parameters=("target",),
                required=("target",),
                positionals=({"name": "target"},),
                end_of_options=True,
            ),
        },
    )
    async with Runtime(tools=ToolConfig.local(provider)) as runtime:
        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "work", python=sys.executable)
        ) as session:
            ok = (await session.run('await tools.cli.strict(target="hello")')).raise_for_status()
            assert ok.value == ["hello"]

            injected = await session.run('await tools.cli.strict(target="--pre=evil")')
            assert injected.status == "error"
            assert injected.error is not None
            assert "cannot start with '-'" in injected.error.message

            nul_injected = await session.run(r'await tools.cli.strict(target="ok\x00bad")')
            assert nul_injected.status == "error"

            separated = (
                await session.run('await tools.cli.with_separator(target="-dash-literal")')
            ).raise_for_status()
            assert separated.value == ["--", "-dash-literal"]


@pytest.mark.asyncio
async def test_file_artifact_store_protects_index_rejects_symlinks_and_handles_concurrency(
    tmp_path: Path,
) -> None:
    store_dir = tmp_path / "artifacts"
    store = FileArtifactStore(store_dir)
    store.save("legit.txt", "safe-data")

    for forbidden in (
        ".artifacts.json",
        ".ARTIFACTS.JSON",
        ".artifacts.json/sub.txt",
        ".artifacts.lock",
        ".ARTIFACTS.LOCK",
        ".artifacts-temp.tmp",
        ".",
        "..",
        "",
        "/abs.txt",
        "dir/../escape.txt",
        "bad\x00name.txt",
    ):
        with pytest.raises(ValueError):
            store.save(forbidden, "tamper")
        with pytest.raises(ValueError):
            store.delete(forbidden)

    # Symlink inside storage root must be rejected on save/load/delete.
    symlink_path = store_dir / "link.txt"
    symlink_path.symlink_to(store_dir / "legit.txt")
    with pytest.raises(ValueError, match="symlink"):
        store.save("link.txt", "overwrite-through-link")
    with pytest.raises(ValueError, match="symlink"):
        store.delete("link.txt")
    assert store.load("legit.txt") == "safe-data"

    # Concurrent saves across threads must not corrupt .artifacts.json.
    def write_one(i: int) -> None:
        FileArtifactStore(store_dir).save(f"concurrent/item-{i}.json", {"i": i})

    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(write_one, range(16)))
    names = {item["name"] for item in store.list()}
    assert {f"concurrent/item-{i}.json" for i in range(16)} <= names


@pytest.mark.asyncio
async def test_satellite_and_mcp_http_reject_browser_origin_and_caller_or_session_spoofing(
    tmp_path: Path,
) -> None:
    seen_callers: list[str] = []

    def observe_policy(request: BoundaryRequest, context: BoundaryContext) -> PolicyDecision:
        if request.target == "artifacts" and request.method == "save":
            seen_callers.append(context.caller)
        return PolicyDecision.allow(rule_id="ok", reason="allowed")

    async def authenticate(headers: dict[str, str]) -> dict[str, Any] | None:
        auth = headers.get("authorization", "")
        if auth == "Bearer jwt-alice":
            return {"user_id": "alice"}
        if auth == "Bearer jwt-bob":
            return {"user_id": "bob"}
        return None

    async with Runtime(
        storage=FileStorage(tmp_path / "sat-ws", layout="flat"),
        middleware=[policy_middleware(observe_policy)],
    ) as host_runtime:
        # 1. Insecure local-dev satellite MUST still reject browser Origin headers (CSWSH/CSRF).
        dev_sat = SatelliteServer(
            host_runtime,
            executor_factory=lambda: LocalPython(
                workdir=tmp_path / "dev-work", python=sys.executable
            ),
            insecure=True,
            host="127.0.0.1",
            port=0,
        )
        await dev_sat.start()
        try:
            async with httpx.AsyncClient(base_url=dev_sat.url) as http:
                resp = await http.post(
                    "/sessions",
                    json={},
                    headers={"Origin": "https://evil.example"},
                )
                assert resp.status_code == 403

            ws_url = dev_sat.url.replace("http://", "ws://") + "/worker"
            with pytest.raises(InvalidStatus) as rejected:
                async with connect(ws_url, origin="https://evil.example"):
                    pass
            assert rejected.value.response.status_code == 403
        finally:
            await dev_sat.close()

        # 2. Authenticated satellite forces caller="sdk" on /call and checks session ownership on non-tools.
        auth_sat = SatelliteServer(
            host_runtime,
            executor_factory=lambda: LocalPython(
                workdir=tmp_path / "auth-work", python=sys.executable
            ),
            authenticate=authenticate,
            host="127.0.0.1",
            port=0,
        )
        await auth_sat.start()
        try:
            async with RuntimeClient.connect(auth_sat.url, token="jwt-alice") as alice_client:
                async with alice_client.session() as alice_session:
                    async with httpx.AsyncClient(
                        base_url=auth_sat.url,
                        headers={"Authorization": "Bearer jwt-alice"},
                    ) as alice_http:
                        # Attempt to spoof caller="interpreter" on /call.
                        spoof_caller = await alice_http.post(
                            "/call",
                            json={
                                "target": "artifacts",
                                "method": "save",
                                "arguments": {"name": "a.txt", "data": "ok"},
                                "caller": "interpreter",
                            },
                        )
                        assert spoof_caller.status_code == 200

                    async with httpx.AsyncClient(
                        base_url=auth_sat.url,
                        headers={"Authorization": "Bearer jwt-bob"},
                    ) as bob_http:
                        # Bob passing Alice's session_id on a non-tool /call must get 403.
                        cross_sid = await bob_http.post(
                            "/call",
                            json={
                                "target": "artifacts",
                                "method": "save",
                                "arguments": {"name": "b.txt", "data": "nope"},
                                "session_id": alice_session.id,
                            },
                        )
                        assert cross_sid.status_code == 403
        finally:
            await auth_sat.close()

    assert seen_callers == ["sdk"]

    # 3. Non-ASCII Authorization header must return 401 (never HTTP 500 TypeError) and bare-string allowed_origins is rejected.
    async with Runtime() as static_runtime:
        bad_origins: Any = "https://app.example"
        with pytest.raises(TypeError, match="allowed_origins"):
            SatelliteServer(
                static_runtime,
                executor_factory=lambda: LocalPython(python=sys.executable),
                auth_token="ascii-token",
                allowed_origins=bad_origins,
            )
        static_sat = SatelliteServer(
            static_runtime,
            executor_factory=lambda: LocalPython(
                workdir=tmp_path / "static-work", python=sys.executable
            ),
            auth_token="ascii-token",
            allowed_origins=("https://allowed.example",),
            host="127.0.0.1",
            port=0,
        )
        await static_sat.start()
        try:
            async with httpx.AsyncClient(base_url=static_sat.url) as http:
                non_ascii = await http.post(
                    "/sessions",
                    json={},
                    headers=[(b"Authorization", b"Bearer caf\xe9")],
                )
                assert non_ascii.status_code == 401

                # Duplicate Origin headers (evil + allowed) must be rejected with 403.
                dup_origin = await http.post(
                    "/sessions",
                    json={},
                    headers=[
                        ("Authorization", "Bearer ascii-token"),
                        ("Origin", "https://evil.example"),
                        ("Origin", "https://allowed.example"),
                    ],
                )
                assert dup_origin.status_code == 403
        finally:
            await static_sat.close()

    # 4. MCP Streamable HTTP rejects browser Origin headers even when token=None (--insecure-local-dev).
    async with Runtime() as mcp_runtime:
        mcp_server = create_mcp_server(
            mcp_runtime, executor=LocalPython(workdir=tmp_path / "mcp-work", python=sys.executable)
        )
        asgi_app = streamable_http_app(mcp_server, token=None)
        transport = httpx.ASGITransport(app=asgi_app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            resp = await client.post(
                "/mcp",
                json={"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}},
                headers={"Origin": "https://evil.example"},
            )
            assert resp.status_code == 403


@pytest.mark.asyncio
async def test_deno_runner_passes_deny_ffi_and_sys_and_sensitive_files_are_owner_only(
    tmp_path: Path, deno_cache_dir: Path
) -> None:
    executor = Pyodide(deno_dir=deno_cache_dir)
    argv = executor._run_argv(
        Path("/marionette/executors/deno_runner/main.ts"), deno_cache_dir, tmp_path / "pkg"
    )
    assert "--deny-ffi" in argv
    assert "--deny-sys" in argv
    assert "--deny-env" in argv
    assert "--deny-run" in argv
    assert "--deny-net" in argv

    # Real Pyodide run still succeeds cleanly with --deny-ffi and --deny-sys.
    async with Runtime() as runtime:
        async with runtime.session(executor=executor) as session:
            assert (await session.run("20 + 22")).raise_for_status().value == 42

    if os.name == "posix":
        audit_file = tmp_path / "audit.jsonl"
        # Pre-existing world-readable audit file must be tightened to 0o600 on write.
        audit_file.write_text("", encoding="utf-8")
        os.chmod(audit_file, 0o644)
        sink = JsonlAuditSink(audit_file)
        audit = AuditLog(sink=sink, retain_entries=False)
        audit.record(
            kind="tool.policy.allowed",
            request=BoundaryRequest("code", "run", {}),
            context=BoundaryContext(caller="sdk", session_id="s1"),
        )
        assert stat.S_IMODE(audit_file.stat().st_mode) == 0o600

        approvals_dir = tmp_path / "approvals"
        mgr = ApprovalManager(FileApprovalStore(approvals_dir))
        req = mgr.create(
            action="ops.run",
            arguments={},
            rule_id="r1",
            reason="confirm",
            caller="interpreter",
            session_id="s1",
        )
        assert stat.S_IMODE(approvals_dir.stat().st_mode) == 0o700
        assert stat.S_IMODE((approvals_dir / f"{req.id}.json").stat().st_mode) == 0o600
