from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from marionette import CodeRuntime, LocalSubprocessExecutor, Sandbox


@pytest.mark.asyncio
async def test_runtime_start_close_and_reset_are_explicit_idempotent_lifecycle_controls(tmp_path: Path) -> None:
    runtime = CodeRuntime(
        executor=LocalSubprocessExecutor(workdir=tmp_path / "work", venv="none"),
        sandbox=Sandbox.locked(),
    )

    await runtime.start()
    await runtime.start()
    first = await runtime.run("value = 42", timeout=10.0)
    second = await runtime.run("value", timeout=10.0)
    await runtime.reset()
    reset_result = await runtime.run('"value" in globals()', timeout=10.0)
    await runtime.close()
    await runtime.close()
    one_shot = await runtime.run('"fresh" in globals()', timeout=10.0)

    assert first.status == "ok"
    assert second.status == "ok"
    assert second.value == 42
    assert reset_result.status == "ok"
    assert reset_result.value is False
    assert runtime.is_running is False
    assert one_shot.status == "ok"
    assert one_shot.value is False
    assert runtime.is_running is False


@pytest.mark.asyncio
async def test_runtime_interrupt_stops_running_code_recovers_session_and_emits_event(tmp_path: Path) -> None:
    runtime = CodeRuntime(
        executor=LocalSubprocessExecutor(workdir=tmp_path / "work", venv="none"),
        sandbox=Sandbox.locked(),
    )

    async with runtime:
        running = asyncio.create_task(
            runtime.run(
                '''
import time
time.sleep(30)
"late"
''',
                timeout=60.0,
            )
        )
        await asyncio.sleep(0.2)
        await runtime.interrupt()
        interrupted = await running
        recovered = await runtime.run("6 * 7", timeout=10.0)

    assert interrupted.status == "interrupted"
    assert interrupted.error.kind == "interrupted"
    assert interrupted.events[-1].kind == "run.completed"
    assert interrupted.events[-1].data["error"]["kind"] == "interrupted"
    assert recovered.status == "ok"
    assert recovered.value == 42


@pytest.mark.asyncio
async def test_runtime_context_manager_closes_session_after_user_exception(tmp_path: Path) -> None:
    runtime = CodeRuntime(
        executor=LocalSubprocessExecutor(workdir=tmp_path / "work", venv="none"),
        sandbox=Sandbox.locked(),
    )

    with pytest.raises(RuntimeError, match="boom"):
        async with runtime:
            await runtime.run("value = 10", timeout=10.0)
            raise RuntimeError("boom")

    assert runtime.is_running is False
    result = await runtime.run('"value" in globals()', timeout=10.0)
    assert result.status == "ok"
    assert result.value is False
