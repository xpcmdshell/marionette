from __future__ import annotations

import json
import subprocess
import sys


def test_native_execution_works_without_modal_and_modal_reports_install_requirement(tmp_path):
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
def without_modal(name, *args, **kwargs):
    if name == "modal" or name.startswith("modal."):
        raise ModuleNotFoundError("No module named modal")
    return original_import(name, *args, **kwargs)
builtins.__import__ = without_modal

from marionette import LocalPython, ModalPython, Runtime

async def main():
    async with Runtime() as runtime:
        async with runtime.session(executor=LocalPython(workdir=sys.argv[1], python=sys.executable)) as session:
            result = await session.run("6 * 7", timeout=10)
            assert result.status == "ok", result.error
        try:
            async with runtime.session(executor=ModalPython()):
                raise AssertionError("Modal ran without SDK")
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
    assert "marionette[modal]" in report["error"]
