from __future__ import annotations

import os
from pathlib import Path
from typing import Any

import pytest

from marionette import Pyodide, PythonToolProvider, Runtime


def add(a: int, b: int) -> int:
    return a + b


@pytest.mark.asyncio
async def test_pyodide_python_calls_host_tool_through_runtime_boundary(tmp_path: Path) -> None:
    observed_calls: list[tuple[str, dict[str, Any], str]] = []

    async def audit_middleware(request: Any, context: Any, call_next: Any) -> Any:
        observed_calls.append((request.name, request.arguments, context.caller))
        return await call_next(request, context)

    runtime = Runtime(
        tools=[PythonToolProvider(namespace="math", functions={"add": add})],
        tool_middleware=[audit_middleware],
    )

    async with runtime:
        async with runtime.session(
            executor=Pyodide(
                deno_executable=os.environ.get("MARIONETTE_DENO", "deno"),
                deno_dir=tmp_path / "deno-cache",
            )
        ) as session:
            result = await session.run(
                """
value = await tools.math.add(a=20, b=22)
value
""",
                timeout=120.0,
            )

    assert result.status == "ok"
    assert result.value == 42
    assert observed_calls == [("math.add", {"a": 20, "b": 22}, "interpreter")]
