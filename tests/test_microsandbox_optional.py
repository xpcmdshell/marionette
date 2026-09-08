from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path


def test_native_execution_remains_available_without_microsandbox(tmp_path: Path) -> None:
    completed = subprocess.run(
        [
            sys.executable,
            "-c",
            """
import asyncio
import builtins
import json
import sys

original_import = builtins.__import__
def without_microsandbox(name, *args, **kwargs):
    if name == "microsandbox" or name.startswith("microsandbox."):
        raise ModuleNotFoundError("No module named microsandbox")
    return original_import(name, *args, **kwargs)
builtins.__import__ = without_microsandbox

from marionette import LocalPython, MicrosandboxPython, Runtime

async def main():
    async with Runtime() as runtime:
        async with runtime.session(executor=LocalPython(workdir=sys.argv[1], python=sys.executable)) as session:
            result = await session.run("6 * 7", timeout=10)
            assert result.status == "ok", result.error
        try:
            async with runtime.session(executor=MicrosandboxPython()):
                raise AssertionError("Microsandbox ran without its SDK")
        except ImportError as exc:
            print(json.dumps({"local": result.value, "error": str(exc)}))

asyncio.run(main())
""",
            str(tmp_path),
        ],
        text=True,
        capture_output=True,
        timeout=30,
    )
    assert completed.returncode == 0, completed.stderr
    report = json.loads(completed.stdout)
    assert report["local"] == 42
    assert "marionette[microsandbox]" in report["error"]
