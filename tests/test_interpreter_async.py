from __future__ import annotations

import asyncio
from typing import Any

import pytest

from marionette import Executor, PythonToolProvider, Runtime, ToolConfig


@pytest.mark.asyncio
async def test_guest_gather_correlates_out_of_order_host_tool_replies(
    interpreter_executor: Executor,
) -> None:
    entered: list[str] = []
    completed: list[str] = []
    both_entered = asyncio.Event()
    second_completed = asyncio.Event()
    release = {"first": asyncio.Event(), "second": asyncio.Event()}

    async def gate(label: str) -> dict[str, str]:
        entered.append(label)
        if len(entered) == 2:
            both_entered.set()
        await release[label].wait()
        completed.append(label)
        if label == "second":
            second_completed.set()
        return {"label": label, "reply": f"reply:{label}"}

    runtime = Runtime(
        tools=ToolConfig.local([PythonToolProvider(namespace="coord", functions={"gate": gate})])
    )
    async with runtime:
        async with runtime.session(executor=interpreter_executor) as session:
            run = asyncio.create_task(
                session.run(
                    """
import asyncio

replies = await asyncio.gather(
    tools.coord.gate(label="first"),
    tools.coord.gate(label="second"),
)
{"replies": replies}
""",
                    timeout=15.0,
                )
            )
            await asyncio.wait_for(both_entered.wait(), timeout=15.0)
            assert set(entered) == {"first", "second"}

            release["second"].set()
            await asyncio.wait_for(second_completed.wait(), timeout=15.0)
            release["first"].set()
            result = await run

    assert result.status == "ok"
    assert result.value == {
        "replies": [
            {"label": "first", "reply": "reply:first"},
            {"label": "second", "reply": "reply:second"},
        ]
    }
    assert completed == ["second", "first"]


@pytest.mark.asyncio
async def test_guest_gather_return_exceptions_preserves_host_error_and_continues(
    interpreter_executor: Executor,
) -> None:
    entered: list[str] = []
    completed: list[str] = []
    both_entered = asyncio.Event()
    failed = asyncio.Event()
    release = {"good": asyncio.Event(), "bad": asyncio.Event()}

    async def outcome(label: str) -> str:
        entered.append(label)
        if len(entered) == 2:
            both_entered.set()
        await release[label].wait()
        completed.append(label)
        if label == "bad":
            failed.set()
            raise ValueError("planned host failure")
        return f"success:{label}"

    async def echo(label: str) -> str:
        return f"echo:{label}"

    runtime = Runtime(
        tools=ToolConfig.local(
            [PythonToolProvider(namespace="coord", functions={"outcome": outcome, "echo": echo})]
        )
    )
    async with runtime:
        async with runtime.session(executor=interpreter_executor) as session:
            run = asyncio.create_task(
                session.run(
                    """
import asyncio

outcomes = await asyncio.gather(
    tools.coord.outcome(label="good"),
    tools.coord.outcome(label="bad"),
    return_exceptions=True,
)
observed = [
    {"kind": "error", "message": str(item)} if isinstance(item, BaseException)
    else {"kind": "value", "value": item}
    for item in outcomes
]
follow_up = await tools.coord.echo(label="after-error")
{"observed": observed, "follow_up": follow_up}
""",
                    timeout=15.0,
                )
            )
            await asyncio.wait_for(both_entered.wait(), timeout=15.0)
            assert set(entered) == {"good", "bad"}

            release["bad"].set()
            await asyncio.wait_for(failed.wait(), timeout=15.0)
            release["good"].set()
            result = await run

    assert result.status == "ok"
    assert result.value == {
        "observed": [
            {"kind": "value", "value": "success:good"},
            {"kind": "error", "message": "planned host failure"},
        ],
        "follow_up": "echo:after-error",
    }
    assert completed == ["bad", "good"]


@pytest.mark.asyncio
async def test_guest_task_group_runs_sibling_finally_and_catches_failure(
    interpreter_executor: Executor,
) -> None:
    side_effects: list[str] = []

    async def record(label: str) -> dict[str, Any]:
        side_effects.append(label)
        return {"label": label, "count": len(side_effects)}

    runtime = Runtime(
        tools=ToolConfig.local(
            [PythonToolProvider(namespace="coord", functions={"record": record})]
        )
    )
    async with runtime:
        async with runtime.session(executor=interpreter_executor) as session:
            result = await session.run(
                """
import asyncio

started = asyncio.Event()

async def sibling():
    try:
        started.set()
        await asyncio.Event().wait()
    finally:
        await tools.coord.record(label="sibling-finally")

async def failing():
    await started.wait()
    raise RuntimeError("task group boom")

caught = []
try:
    async with asyncio.TaskGroup() as group:
        group.create_task(sibling())
        group.create_task(failing())
except* RuntimeError as errors:
    caught = [str(error) for error in errors.exceptions]

continued = await tools.coord.record(label="after-task-group")
{"caught": caught, "continued": continued}
""",
                timeout=15.0,
            )

    assert result.status == "ok"
    assert result.value == {
        "caught": ["task group boom"],
        "continued": {"label": "after-task-group", "count": 2},
    }
    assert side_effects == ["sibling-finally", "after-task-group"]


@pytest.mark.asyncio
async def test_guest_wait_for_cancellation_runs_finally_and_reuses_interpreter(
    interpreter_executor: Executor,
) -> None:
    runtime = Runtime()
    async with runtime:
        async with runtime.session(executor=interpreter_executor) as session:
            first = await session.run(
                """
import asyncio

events = []
started = asyncio.Event()

class Marker:
    async def __aenter__(self):
        events.append("entered")
        return self

    async def __aexit__(self, exc_type, exc, traceback):
        events.append(["exited", exc_type is not None])
        return False

async def wait_forever():
    try:
        started.set()
        await asyncio.Event().wait()
    finally:
        events.append("finally")

try:
    async with Marker():
        task = asyncio.create_task(wait_forever())
        await started.wait()
        await asyncio.wait_for(task, timeout=0)
except TimeoutError:
    events.append("timed-out")

after_timeout = "continued"
{"events": events, "after_timeout": after_timeout}
""",
                timeout=15.0,
            )
            second = await session.run("after_timeout + '-again'", timeout=15.0)

    assert first.status == "ok"
    assert first.value == {
        "events": ["entered", "finally", ["exited", True], "timed-out"],
        "after_timeout": "continued",
    }
    assert second.status == "ok"
    assert second.value == "continued-again"


@pytest.mark.asyncio
async def test_cancelled_guest_awaiter_does_not_misroute_late_host_reply(
    interpreter_executor: Executor,
) -> None:
    entered = asyncio.Event()
    release = asyncio.Event()
    returned = asyncio.Event()

    async def slow() -> str:
        entered.set()
        await release.wait()
        returned.set()
        return "late reply"

    async def ready() -> None:
        await entered.wait()

    async def finish() -> str:
        release.set()
        await returned.wait()
        return "current reply"

    provider = PythonToolProvider(
        namespace="coord", functions={"slow": slow, "ready": ready, "finish": finish}
    )
    async with Runtime(tools=ToolConfig.local([provider])) as runtime:
        async with runtime.session(executor=interpreter_executor) as session:
            result = await session.run(
                """
import asyncio
pending = asyncio.create_task(tools.coord.slow())
await tools.coord.ready()
pending.cancel()
try:
    await pending
except asyncio.CancelledError:
    pass
reply = await tools.coord.finish()
{"cancelled": pending.cancelled(), "reply": reply}
""",
                timeout=15,
            )
            assert result.status == "ok", result.error
            assert result.value == {"cancelled": True, "reply": "current reply"}
            recovered = await session.run("await tools.coord.finish()", timeout=15)
            assert recovered.status == "ok", recovered.error
            assert recovered.value == "current reply"
