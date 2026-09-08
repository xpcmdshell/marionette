from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest

from marionette import Executor, LocalPython, MicrosandboxPython, ModalPython, Pyodide


@pytest.fixture(
    params=["local", "pyodide"]
    + (["modal"] if os.environ.get("MARIONETTE_RUN_MODAL_E2E") == "1" else [])
    + (["microsandbox"] if os.environ.get("MARIONETTE_RUN_MICROSANDBOX_E2E") == "1" else [])
)
def interpreter_executor(request: pytest.FixtureRequest, tmp_path: Path) -> Executor:
    if request.param == "local":
        return LocalPython(workdir=tmp_path / "work", python=sys.executable)
    if request.param == "modal":
        return ModalPython(app_name="marionette-tests", sandbox_timeout=180)
    if request.param == "microsandbox":
        return MicrosandboxPython()
    return Pyodide(
        deno_executable=os.environ.get("MARIONETTE_DENO", "deno"),
        deno_dir=tmp_path / "deno-cache",
    )
