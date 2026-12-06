from __future__ import annotations

import json
import subprocess
import sys

import pytest

from marionette import SpritePython


def test_native_execution_works_without_sprites_and_sprite_reports_install_requirement(tmp_path):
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
def without_sprites(name, *args, **kwargs):
    if name == "sprites" or name.startswith("sprites."):
        raise ModuleNotFoundError("No module named sprites")
    return original_import(name, *args, **kwargs)
builtins.__import__ = without_sprites

from marionette import LocalPython, Runtime, SpritePython

async def main():
    async with Runtime() as runtime:
        async with runtime.session(executor=LocalPython(workdir=sys.argv[1], python=sys.executable)) as session:
            result = await session.run("6 * 7", timeout=10)
            assert result.status == "ok", result.error
        try:
            async with runtime.session(executor=SpritePython(token="test-token")):
                raise AssertionError("Sprite ran without SDK")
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
    assert "marionette[sprites]" in report["error"]


@pytest.mark.parametrize(
    "options",
    [
        {"setup_commands": ("python -m pip install cowsay",)},
        {"setup_commands": ((),)},
        {"setup_commands": (("python", "bad\0argument"),)},
        {"env": {"INVALID=NAME": "value"}},
        {"env": {"NAME": 42}},
    ],
)
def test_invalid_backend_configuration_is_rejected_before_opening(options):
    with pytest.raises((TypeError, ValueError)):
        SpritePython(**options)
