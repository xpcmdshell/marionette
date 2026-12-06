from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest

from marionette import Executor, LocalPython, Pyodide


@pytest.fixture(scope="session")
def deno_cache_dir(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Share one prepared Deno/Pyodide runtime cache across tests without touching user state."""
    return tmp_path_factory.mktemp("marionette-deno-cache")


@pytest.fixture(params=["local", "pyodide"])
def interpreter_executor(
    request: pytest.FixtureRequest, tmp_path: Path, deno_cache_dir: Path
) -> Executor:
    if request.param == "local":
        return LocalPython(workdir=tmp_path / "work", python=sys.executable)
    return Pyodide(
        deno_executable=os.environ.get("MARIONETTE_DENO", "deno"),
        deno_dir=deno_cache_dir,
    )
