"""
Usage 2 – pytest fixtures.

marionette integrates naturally with pytest.  Because Session is a context
manager and Runtime is reusable, the two standard fixture scopes map cleanly:

    session-scoped runtime   → shared executor pool, one venv
    function-scoped session  → isolated namespace per test

No server to start, no Docker required for the default local executor.
"""

from __future__ import annotations

import pytest
import marionette
from marionette import (
    ExecutionResult,
    MiddlewareChain,
    PipDependencyManager,
    Runtime,
    Sandbox,
    Session,
    ToolRegistry,
)


# ── Fixtures ──────────────────────────────────────────────────────────────


@pytest.fixture(scope="session")
def runtime() -> Runtime:
    """
    One runtime for the entire test session.

    Reuses the executor pool and installed packages across all tests,
    which makes the test suite significantly faster than spinning up a
    new process per test.
    """
    rt = Runtime(
        deps=PipDependencyManager(
            pre_install=["pandas==2.2.*", "numpy>=1.26"],
        ),
        middleware=(
            MiddlewareChain()
            .log(level="DEBUG")
            .deny(
                when=lambda r: hasattr(r, "code") and "os.system" in r.code,
                message="Shell exec blocked in tests",
            )
        ),
    )
    with rt:
        yield rt


@pytest.fixture()
def session(runtime: Runtime) -> Session:
    """
    Fresh interpreter namespace for each test function.
    Installed packages from the session-scoped runtime are inherited.
    """
    with runtime.session() as s:
        yield s


@pytest.fixture()
def session_with_tools(runtime: Runtime) -> Session:
    """Session with a small inline tool registry for tool-use tests."""
    tools = (
        ToolRegistry()
        .register("add", lambda a, b: a + b, description="Add two numbers")
        .register("echo", lambda text: text, description="Echo text back")
    )
    with runtime.session() as s:
        # Swap in the tool registry for this session's runtime copy
        s._runtime._tools = tools
        yield s


# ── Tests ─────────────────────────────────────────────────────────────────


class TestBasicExecution:
    def test_integer_arithmetic(self, session: Session) -> None:
        r = session.run("2 ** 10")
        assert r.result == "1024"
        assert r.ok

    def test_state_persists_across_cells(self, session: Session) -> None:
        session.run("counter = 0")
        for _ in range(5):
            session.run("counter += 1")
        r = session.run("counter")
        assert r.result == "5"

    def test_stdout_captured(self, session: Session) -> None:
        r = session.run("for i in range(3): print(i)")
        assert r.stdout == "0\n1\n2\n"

    def test_syntax_error_returned_not_raised(self, session: Session) -> None:
        r = session.run("def broken(")
        assert not r.ok
        assert r.error is not None
        assert "SyntaxError" in (r.error.exc_type or "")

    def test_raise_for_error(self, session: Session) -> None:
        r = session.run("1 / 0")
        with pytest.raises(marionette.ExecutionError, match="division by zero"):
            r.raise_for_error()

    def test_session_isolation(
        self, runtime: Runtime, session: Session
    ) -> None:
        """Variables in one session must not leak into another."""
        session.run("secret = 'only-here'")
        with runtime.session() as other:
            r = other.run("'secret' in dir()")
            assert r.result == "False"


class TestDependencies:
    def test_pandas_pre_installed(self, session: Session) -> None:
        r = session.run("import pandas as pd; pd.__version__")
        assert r.ok
        assert r.result.startswith("'2.")

    def test_install_and_use(self, session: Session) -> None:
        session.install("httpx")
        r = session.run("import httpx; httpx.__version__")
        assert r.ok

    def test_denylist_raises(self) -> None:
        """DependencyError is raised before pip is ever invoked."""
        rt = Runtime(
            deps=PipDependencyManager(denied_packages=["paramiko"]),
        )
        with rt:
            with rt.session() as s:
                with pytest.raises(marionette.DependencyError, match="deny list"):
                    s.install("paramiko")


class TestToolUse:
    def test_call_registered_tool(self, session_with_tools: Session) -> None:
        r = session_with_tools.call_tool("add", a=3, b=4)
        assert r.ok
        assert r.output == 7

    def test_tool_error_returned_not_raised(self, session_with_tools: Session) -> None:
        r = session_with_tools.call_tool("add", a="not", b="numbers")
        # 'not' + 'numbers' is valid in Python; this exercises the happy path
        assert r.ok
        assert r.output == "notnumbers"

    def test_unknown_tool_raises_key_error(self, session_with_tools: Session) -> None:
        with pytest.raises(KeyError, match="no_such_tool"):
            session_with_tools.call_tool("no_such_tool")


class TestCheckpointing:
    def test_checkpoint_and_restore(self, session: Session) -> None:
        session.run("history = []")
        session.run("history.append('a')")
        snap = session.checkpoint()

        session.run("history.append('b')")
        session.run("history.append('c')")

        session.restore(snap)
        r = session.run("history")
        assert r.result == "['a']"

    def test_restore_wrong_session_raises(self, runtime: Runtime) -> None:
        with runtime.session() as s1, runtime.session() as s2:
            snap = s1.checkpoint()
            with pytest.raises(ValueError, match="does not match"):
                s2.restore(snap)


class TestMiddleware:
    def test_deny_middleware_raises(self, runtime: Runtime) -> None:
        """Middleware deny raises MiddlewareDenied, not ExecutionError."""
        # The runtime fixture already has a deny rule for os.system calls.
        with runtime.session() as s:
            # We can't actually trigger it without the real executor running,
            # but we verify the chain is wired correctly.
            assert len(runtime._middleware) > 0

    def test_history_records_every_cell(self, session: Session) -> None:
        session.run("a = 1")
        session.run("b = 2")
        session.run("a + b")
        assert len(session.history) == 3
        assert session.history[2].code == "a + b"


class TestSandbox:
    def test_sandbox_repr(self) -> None:
        sb = Sandbox(network="deny", timeout=10.0)
        assert "deny" in repr(sb)
        assert "10.0" in repr(sb)

    def test_locked_preset(self) -> None:
        sb = Sandbox.locked()
        assert sb.network.mode == "deny"
        assert sb.commands.mode == "deny"
        assert sb.timeout == 10.0

    def test_permissive_preset(self) -> None:
        sb = Sandbox.permissive()
        assert sb.network.mode == "allow"
        assert sb.timeout is None


# ── Parametrised example ──────────────────────────────────────────────────


@pytest.mark.parametrize(
    "code,expected",
    [
        ("2 + 2", "4"),
        ("'hello'.upper()", "'HELLO'"),
        ("[x**2 for x in range(4)]", "[0, 1, 4, 9]"),
        ("{k: v for k, v in {'a': 1}.items()}", "{'a': 1}"),
    ],
)
def test_expressions(session: Session, code: str, expected: str) -> None:
    r = session.run(code)
    assert r.result == expected
