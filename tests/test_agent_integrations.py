"""Real framework dispatch against an interpreter, independent of paid model runs."""

from __future__ import annotations

import asyncio
import inspect
import json
import sys
from contextlib import AsyncExitStack
from typing import TYPE_CHECKING, Any
from uuid import uuid4

import pytest

from marionette import LocalPython, Runtime, RuntimeClient, SatelliteServer, ToolConfig, tool

if TYPE_CHECKING:
    from agents import Tool


@pytest.mark.asyncio
async def test_registered_tools_retain_state_across_calls_and_follow_reset() -> None:
    pytest.importorskip("langchain")
    pytest.importorskip("copilot")
    from copilot.tools import ToolInvocation, ToolResult

    from marionette.integrations.copilot import copilot_tools
    from marionette.integrations.langchain import CodeMode

    async def read_report() -> bytes:
        return b"checkout"

    async with (
        Runtime(tools=ToolConfig.local([read_report])) as app,
        app.agent_session(
            executor=LocalPython(python=sys.executable),
            tool_name="analyze",
            reset_tool_name="restart",
        ) as session,
    ):
        by_name = {tool.name: tool for tool in copilot_tools(session)}

        async def call(name: str, **arguments: str) -> ToolResult:
            handler = by_name[name].handler
            assert handler is not None
            result = handler(ToolInvocation(tool_name=name, arguments=arguments))
            if inspect.isawaitable(result):
                return await result
            return result

        code = "report = await tools.app.read_report()\nreport"
        response = await call("analyze", code=code)
        assert response.result_type == "success"
        assert json.loads(response.text_result_for_llm)["value"] == {
            "__marionette_bytes__": "Y2hlY2tvdXQ="
        }
        group = CodeMode(session)
        tools = {tool.name: tool for tool in group.tools}
        follow_up = await tools["analyze"].ainvoke({"code": "report.decode()"})
        assert follow_up["value"] == "checkout"
        reset = await call("restart")
        assert reset.result_type == "success"
        restored = await tools["analyze"].ainvoke({"code": "'report' in globals()"})
        assert restored["value"] is False
        failure = await call("analyze", code="1 / 0")
        assert failure.result_type == "failure"
        assert json.loads(failure.text_result_for_llm)["error"]["kind"]


@pytest.mark.asyncio
async def test_langchain_preserves_work_until_an_explicit_reset() -> None:
    pytest.importorskip("langchain")
    from langchain_core.messages import ToolCall

    from marionette.integrations.langchain import CodeMode

    async with (
        Runtime() as app,
        app.agent_session(executor=LocalPython(python=sys.executable)) as session,
    ):
        execute, reset = CodeMode(session).tools
        await execute.ainvoke({"code": "minutes = [18, 33]"})
        invalid_reset = await reset.ainvoke(
            ToolCall(type="tool_call", name=reset.name, args={"config": 1}, id="invalid-reset")
        )
        rejected = await execute.ainvoke(
            ToolCall(
                type="tool_call",
                name=execute.name,
                args={"self": 1, "code": "minutes.clear()"},
                id="invalid-run",
            )
        )
        assert invalid_reset.status == rejected.status == "error"
        assert (await execute.ainvoke({"code": "sum(minutes)"}))["value"] == 51

        await reset.ainvoke({})
        assert (await execute.ainvoke({"code": "'minutes' in globals()"}))["value"] is False


@pytest.mark.asyncio
async def test_pydantic_agent_can_correct_a_tool_call_and_use_a_named_group() -> None:
    pytest.importorskip("pydantic_ai")
    from pydantic_ai import Agent
    from pydantic_ai.messages import (
        ModelMessage,
        ModelResponse,
        TextPart,
        ToolCallPart,
        ToolReturnPart,
    )
    from pydantic_ai.models.function import AgentInfo, FunctionModel

    from marionette.integrations.pydantic_ai import code_toolset

    @tool(description="Look up the on-call team.")
    def owner(service: str) -> str:
        return {"checkout": "payments"}[service]

    async def respond(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        last = messages[-1].parts[-1]
        if isinstance(last, ToolReturnPart):
            if last.outcome == "retried":
                code = "await tools.ops.owner(service='checkout')"
                return ModelResponse(parts=[ToolCallPart("python_code", {"code": code})])
            return ModelResponse(parts=[TextPart(last.model_response_object()["value"])])

        execute = next(t for t in info.function_tools if t.name == "python_code")
        code_schema = execute.parameters_json_schema["properties"]["code"]
        assert code_schema["description"] == "Python code to execute."
        return ModelResponse(parts=[ToolCallPart("python_code", {"code": "1", "timeout": 600})])

    async with (
        Runtime(tools=ToolConfig.local({"ops": [owner]})) as app,
        app.agent_session(executor=LocalPython(python=sys.executable)) as session,
    ):
        agent = Agent(FunctionModel(respond), toolsets=[code_toolset(session)])
        answer = await agent.run("Who owns checkout?")
        assert answer.output == "payments"


async def _invoke_openai(function: Tool, arguments: str) -> str:
    from agents import FunctionTool
    from agents.tool import invoke_function_tool
    from agents.tool_context import ToolContext

    assert isinstance(function, FunctionTool)
    context = ToolContext(
        context=None,
        tool_name=function.name,
        tool_call_id=uuid4().hex,
        tool_arguments=arguments,
    )
    return await invoke_function_tool(function_tool=function, context=context, arguments=arguments)


@pytest.mark.asyncio
@pytest.mark.parametrize("hosted", [False, True])
async def test_openai_tools_share_an_interpreter_across_parallel_calls(hosted: bool) -> None:
    pytest.importorskip("agents")

    from marionette.integrations.openai_agents import openai_tools

    async with AsyncExitStack() as stack:
        if hosted:
            server = await stack.enter_async_context(
                SatelliteServer(
                    Runtime(),
                    executor_factory=lambda: LocalPython(python=sys.executable),
                    auth_token="test",
                )
            )
            client = await stack.enter_async_context(
                RuntimeClient.connect(server.url, token="test")
            )
            session = await stack.enter_async_context(client.session())
        else:
            app = await stack.enter_async_context(Runtime())
            session = await stack.enter_async_context(
                app.session(executor=LocalPython(python=sys.executable))
            )

        async def record(minutes: int) -> int:
            (execute,) = openai_tools(session.as_tool())
            code = f"shift.append({minutes}); len(shift)"
            reply = await _invoke_openai(execute, json.dumps({"code": code}))
            return json.loads(reply)["value"]

        (await session.run("shift = []")).raise_for_status()
        counts = await asyncio.gather(record(18), record(33))
        assert sorted(counts) == [1, 2]
        assert (await session.run("sum(shift)")).raise_for_status().value == 51


@pytest.mark.asyncio
async def test_openai_agent_can_recover_and_request_a_fresh_interpreter() -> None:
    pytest.importorskip("agents")

    from marionette.integrations.openai_agents import openai_tools

    async with (
        Runtime() as app,
        app.agent_session(executor=LocalPython(python=sys.executable)) as agent,
    ):
        execute, reset = openai_tools(agent)
        await _invoke_openai(execute, '{"code":"shift = [18, 33]"}')
        assert "code" in await _invoke_openai(execute, '{"timeout": 600}')
        assert "JSON" in await _invoke_openai(reset, "{")
        assert (await agent.run("sum(shift)")).raise_for_status().value == 51
        await _invoke_openai(reset, "")
        assert (await agent.run("'shift' in globals()")).raise_for_status().value is False

    async with (
        Runtime() as app,
        app.session(executor=LocalPython(python=sys.executable)) as raw_session,
    ):
        invalid: Any = raw_session
        with pytest.raises(TypeError, match="as_tool"):
            openai_tools(invalid)
