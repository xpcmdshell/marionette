from __future__ import annotations

import asyncio
import os
import socket
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

import pytest
import uv

from marionette import (
    FileStorage,
    LocalPython,
    PythonToolProvider,
    Runtime,
    SessionClosedError,
    ToolConfig,
)


def uppercase(text: str) -> str:
    return text.upper()


_DESCENDANT_SERVER = """
import socket
import sys
from pathlib import Path

server = socket.socket()
server.bind(("127.0.0.1", 0))
server.listen()
Path(sys.argv[1]).write_text(str(server.getsockname()[1]))
while True:
    connection, _ = server.accept()
    connection.close()
"""


def _server_accepts(port: int) -> bool:
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=0.1):
            return True
    except OSError:
        return False


async def _wait_for_server(marker: Path, *, running: bool) -> int:
    deadline = time.monotonic() + 10
    port: int | None = None
    while time.monotonic() < deadline:
        if port is None:
            try:
                port = int(marker.read_text())
            except (OSError, ValueError):
                pass
        if port is not None and _server_accepts(port) is running:
            return port
        await asyncio.sleep(0.05)
    state = "accept connections" if running else "stop accepting connections"
    raise AssertionError(f"server did not {state}")


async def _wait_for_file(path: Path) -> None:
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        if path.is_file():
            return
        await asyncio.sleep(0.05)
    raise AssertionError(f"timed out waiting for {path.name}")


@pytest.mark.asyncio
async def test_local_python_keeps_state_and_uses_host_mediated_services(tmp_path: Path) -> None:
    observed: list[tuple[str, dict[str, Any], str]] = []

    async def audit_middleware(request: Any, context: Any, call_next: Any) -> Any:
        observed.append((request.name, request.arguments, context.caller))
        return await call_next(request, context)

    runtime = Runtime(
        storage=FileStorage(tmp_path / "storage", workspace_id="local"),
        tools=ToolConfig.local(
            [PythonToolProvider(namespace="text", functions={"uppercase": uppercase})],
            middleware=[audit_middleware],
        ),
    )

    async with runtime:
        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "work", python=sys.executable)
        ) as session:
            first = await session.run(
                '''
counter = globals().get("counter", 0) + 1
tool_value = await tools.text.uppercase(text="local")
await artifacts.save("note.txt", tool_value)
await workflows.create(
    name="format_note",
    source="""async def run(prefix: str) -> str:
    value = await artifacts.load("note.txt")
    return f'{prefix}:{value}'
""",
)
await artifacts.save("blob.bin", b"abc")
{"counter": counter, "tool_value": tool_value}
''',
                timeout=30.0,
            )
            second = await session.run(
                """
counter = globals().get("counter", 0) + 1
loaded = await artifacts.load("note.txt")
blob = await artifacts.load("blob.bin")
workflow_value = await workflows.format_note(prefix="LOCAL")
{"counter": counter, "loaded": loaded, "blob": list(blob), "workflow_value": workflow_value}
""",
                timeout=30.0,
            )

    assert first.status == "ok"
    assert first.value == {"counter": 1, "tool_value": "LOCAL"}
    assert second.status == "ok"
    assert second.value == {
        "counter": 2,
        "loaded": "LOCAL",
        "blob": [97, 98, 99],
        "workflow_value": "LOCAL:LOCAL",
    }
    assert observed == [("text.uppercase", {"text": "local"}, "interpreter")]


@pytest.mark.asyncio
async def test_local_python_captures_output_top_level_await_and_errors(tmp_path: Path) -> None:
    runtime = Runtime()

    async with runtime:
        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "work", python=sys.executable)
        ) as session:
            result = await session.run(
                """
import asyncio
import sys
print("hello stdout")
print("hello stderr", file=sys.stderr)
await asyncio.sleep(0)
"done"
""",
                timeout=10.0,
            )
            error = await session.run("1 / 0", timeout=10.0)

    assert result.status == "ok"
    assert result.value == "done"
    assert result.stdout == f"hello stdout{os.linesep}"
    assert result.stderr == f"hello stderr{os.linesep}"
    assert error.status == "error"
    assert error.error.kind == "execution"
    assert "ZeroDivisionError" in error.error.traceback


@pytest.mark.asyncio
async def test_native_stdio_cannot_consume_or_corrupt_protocol(tmp_path: Path) -> None:
    async with Runtime() as runtime:
        async with runtime.session(
            executor=LocalPython(workdir=tmp_path, python=sys.executable)
        ) as session:
            result = await session.run(
                r"""
import os, subprocess, sys
print("before")
child = subprocess.run(
    [sys.executable, "-c",
     "import sys; print('child input:', repr(sys.stdin.read())); "
     "print('child error', file=sys.stderr)"],
    stdout=sys.stdout,
    stderr=sys.stderr,
)
os.write(1, b"MRN\x01\x00\xff\n")
sys.stdout.buffer.write("native \u20ac\n".encode())
sys.stdout.flush()
print("after")
persisted = 42
{"exit": child.returncode, "input": sys.stdin.read()}
""",
                timeout=10,
            )
            continued = await session.run("persisted", timeout=10)

    assert result.status == "ok", result.error
    assert result.value == {"exit": 0, "input": ""}
    assert result.stdout == (
        f"before{os.linesep}child input: ''{os.linesep}"
        f"MRN\x01\x00\ufffd\nnative \u20ac\nafter{os.linesep}"
    )
    assert result.stderr == f"child error{os.linesep}"
    assert continued.value == 42


@pytest.mark.asyncio
async def test_native_output_drains_under_subprocess_backpressure_and_errors(
    tmp_path: Path,
) -> None:
    async with Runtime() as runtime:
        async with runtime.session(
            executor=LocalPython(workdir=tmp_path, python=sys.executable)
        ) as session:
            result = await session.run(
                """
import subprocess, sys
subprocess.run(
    [sys.executable, "-c",
     "import os; "
     "[(os.write(1, b'x' * 65536), os.write(2, b'y' * 65536)) for _ in range(32)]"],
    check=True,
)
raise ValueError("after child output")
""",
                timeout=10,
            )
            continued = await session.run("6 * 7", timeout=10)

    assert result.status == "error"
    assert "after child output" in result.error.message
    assert result.stdout == "x" * (32 * 65536)
    assert result.stderr == "y" * (32 * 65536)
    assert continued.value == 42


@pytest.mark.asyncio
async def test_native_execution_does_not_wait_for_inherited_output_eof(tmp_path: Path) -> None:
    async with Runtime() as runtime:
        async with runtime.session(
            executor=LocalPython(workdir=tmp_path, python=sys.executable)
        ) as session:
            launched = await session.run(
                """
import subprocess, sys
child = subprocess.Popen(
    [sys.executable, "-c", "import sys; sys.stdin.read(); print('child finished')"],
    stdin=subprocess.PIPE,
)
42
""",
                timeout=10,
            )
            assert launched.status == "ok", launched.error
            assert launched.value == 42
            finished = await session.run("child.stdin.close()\nchild.wait(timeout=5)", timeout=10)

    assert finished.status == "ok", finished.error
    assert finished.value == 0
    assert finished.stdout == f"child finished{os.linesep}"


@pytest.mark.asyncio
async def test_native_output_preserves_utf8_and_surrogates_across_pipe_reads(
    tmp_path: Path,
) -> None:
    async with Runtime() as runtime:
        async with runtime.session(
            executor=LocalPython(workdir=tmp_path, python=sys.executable)
        ) as session:
            result = await session.run(
                r"""
import sys
text = "\u20ac\ud800\udcff" * 32768
sys.stdout.write(text)
sys.stderr.write(text)
42
""",
                timeout=10,
            )

    assert result.status == "ok", result.error
    assert result.value == 42
    assert result.stdout == "\u20ac\ud800\udcff" * 32768
    assert result.stderr == result.stdout


@pytest.mark.asyncio
async def test_local_python_manages_venv_dependencies(tmp_path: Path) -> None:
    executor = LocalPython(workdir=tmp_path / "work")

    runtime = Runtime(deps=["packaging"])

    async with runtime:
        async with runtime.session(executor=executor) as session:
            result = await session.run(
                """
import sys
from packaging.version import parse
{
    "prefix_is_venv": sys.prefix != sys.base_prefix,
    "parsed": str(parse("2.1.0")),
    "deps": await deps.list(),
}
""",
                timeout=120.0,
            )

    assert result.status == "ok"
    assert result.value == {
        "prefix_is_venv": True,
        "parsed": "2.1.0",
        "deps": ["packaging"],
    }


@pytest.mark.asyncio
async def test_supplied_venv_without_pip_installs_dependencies_and_remains_owned_by_caller(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    environment = tmp_path / "caller-env"
    monkeypatch.setenv("UV_VENV_SEED", "false")
    subprocess.run(
        [
            str(uv.find_uv_bin()),
            "venv",
            "--no-config",
            "--no-python-downloads",
            "--python",
            sys.executable,
            str(environment),
        ],
        check=True,
        capture_output=True,
    )
    marker = environment / "caller-owned.txt"
    marker.write_text("keep")
    python = environment / ("Scripts/python.exe" if sys.platform == "win32" else "bin/python")

    async with Runtime(deps=["packaging"]) as runtime:
        async with runtime.session(executor=LocalPython(python=python)) as session:
            result = await session.run(
                """
import importlib.util
import sys
from packaging.version import Version
{"prefix": sys.prefix, "pip": importlib.util.find_spec("pip") is not None,
 "version": str(Version("v2.1")), "bytes": b"\\x00\\xff"}
"""
            )

    assert result.status == "ok", result.error
    assert Path(result.value["prefix"]).samefile(environment)
    assert result.value["pip"] is False
    assert result.value["version"] == "2.1"
    assert result.value["bytes"] == b"\x00\xff"
    assert marker.read_text() == "keep"


@pytest.mark.asyncio
async def test_local_python_refuses_existing_owned_venv_path(tmp_path: Path) -> None:
    existing = tmp_path / ".venv"
    marker = existing / "caller-owned.txt"
    existing.mkdir()
    marker.write_text("keep")

    with pytest.raises(FileExistsError):
        await LocalPython(venv_path=existing).open()

    assert marker.read_text() == "keep"


@pytest.mark.asyncio
async def test_local_dependency_sync_reports_install_failure_diagnostics(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("UV_NO_INDEX", "1")
    monkeypatch.setenv("PIP_NO_INDEX", "1")
    runtime = Runtime(
        storage=FileStorage(tmp_path / "storage", workspace_id="deps", allow_runtime_deps=True),
    )

    async with runtime:
        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "work", python=sys.executable)
        ) as session:
            added = await session.run('await deps.add("marionette-missing-package")', timeout=30.0)

    assert added.status == "ok"
    assert added.value["installed"] == []
    assert added.value["failed"] == ["marionette-missing-package"]
    assert added.value["diagnostics"][0]["package"] == "marionette-missing-package"
    assert added.value["diagnostics"][0]["returncode"] != 0
    assert "marionette-missing-package" in " ".join(added.value["diagnostics"][0]["command"])
    assert (
        added.value["diagnostics"][0]["stderr_tail"] or added.value["diagnostics"][0]["stdout_tail"]
    )


@pytest.mark.asyncio
async def test_failed_dependency_provisioning_closes_session(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("UV_NO_INDEX", "1")
    monkeypatch.setenv("PIP_NO_INDEX", "1")
    async with Runtime(deps=["marionette-missing-package"]) as runtime:
        session = runtime.session(
            executor=LocalPython(workdir=tmp_path / "work", python=sys.executable)
        )
        with pytest.raises(RuntimeError, match="marionette-missing-package"):
            await session.start()
        with pytest.raises(SessionClosedError):
            await session.run("42")
        with pytest.raises(SessionClosedError):
            await session.start()
        async with runtime.session(
            executor=LocalPython(python=sys.executable), sync_deps=False
        ) as manual:
            result = await manual.run("6 * 7", timeout=10)
            assert result.status == "ok"
            assert result.value == 42


@pytest.mark.asyncio
async def test_local_python_timeout_retires_session_without_implicit_restart(
    tmp_path: Path,
) -> None:
    runtime = Runtime()

    async with runtime:
        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "timed-out", python=sys.executable)
        ) as session:
            timed_out = await session.run(
                """
import time
time.sleep(10)
"unreachable"
""",
                timeout=0.2,
            )
            assert session.is_running is False
            with pytest.raises(RuntimeError):
                await session.run("21 * 2", timeout=10.0)

        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "fresh", python=sys.executable)
        ) as replacement:
            restarted = await replacement.run("21 * 2", timeout=10.0)

    assert timed_out.status == "timeout"
    assert "timed out" in timed_out.error.message
    assert restarted.status == "ok"
    assert restarted.value == 42


@pytest.mark.parametrize("shutdown", ["close", "cancel", "timeout"])
@pytest.mark.asyncio
async def test_native_process_tree_lifetime_covers_blocking_guest_and_descendants(
    tmp_path: Path,
    shutdown: str,
) -> None:
    workdir = tmp_path / shutdown
    workdir.mkdir()
    descendant_marker = workdir / "descendant-port"
    guest_marker = workdir / "guest-port"
    blocking_marker = workdir / "blocking"

    async with Runtime() as runtime:
        session = runtime.session(executor=LocalPython(workdir=workdir, python=sys.executable))
        await session.start()
        launched = await session.run(
            f"""
import socket
import subprocess
import sys
import threading
from pathlib import Path

guest_server = socket.socket()
guest_server.bind(("127.0.0.1", 0))
guest_server.listen()

def accept_guest_connections():
    while True:
        connection, _ = guest_server.accept()
        connection.close()

threading.Thread(target=accept_guest_connections, daemon=True).start()
Path({str(guest_marker)!r}).write_text(str(guest_server.getsockname()[1]))

subprocess.Popen(
    [sys.executable, "-c", {_DESCENDANT_SERVER!r}, {str(descendant_marker)!r}],
    stdin=subprocess.DEVNULL,
    stdout=subprocess.DEVNULL,
    stderr=subprocess.DEVNULL,
    close_fds=True,
)
"started"
""",
            timeout=10,
        )
        assert launched.status == "ok", launched.error

        port = await _wait_for_server(descendant_marker, running=True)
        guest_port = await _wait_for_server(guest_marker, running=True)
        continued = await session.run("6 * 7", timeout=10)
        assert continued.status == "ok", continued.error
        assert continued.value == 42
        assert _server_accepts(port), "descendant died at an execution boundary"
        assert _server_accepts(guest_port), "guest died at an execution boundary"

        running = asyncio.create_task(
            session.run(
                f"""
import time
from pathlib import Path

Path({str(blocking_marker)!r}).write_text("started")
time.sleep(60)
""",
                timeout=1 if shutdown == "timeout" else 30,
            )
        )
        await _wait_for_file(blocking_marker)

        if shutdown == "close":
            await session.close()
        elif shutdown == "cancel":
            await session.cancel()

        interrupted = await running
        expected_status = "timeout" if shutdown == "timeout" else "interrupted"
        assert interrupted.status == expected_status
        assert session.is_running is False
        await _wait_for_server(guest_marker, running=False)
        await _wait_for_server(descendant_marker, running=False)
