from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest

from marionette import Executor, LocalPython, Pyodide


@pytest.fixture(params=["local", "pyodide"])
def interpreter_executor(request: pytest.FixtureRequest, tmp_path: Path) -> Executor:
    if request.param == "local":
        return LocalPython(workdir=tmp_path / "work", python=sys.executable)
    return Pyodide(
        deno_executable=os.environ.get("MARIONETTE_DENO", "deno"),
        deno_dir=tmp_path / "deno-cache",
    )
