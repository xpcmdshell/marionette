from __future__ import annotations

import logging

from marionette.agent_tool import (
    AgentSession,
    CodeExecutionTool,
    OutputBudget,
    ResetSessionTool,
    agent_instructions,
)
from marionette.approvals import ApprovalManager, ApprovalRequest, ApprovalRequiredError
from marionette.boundary import BoundaryMiddleware
from marionette.client import (
    RemoteRuntimeError,
    RemoteRuntimeUnauthorizedError,
    RemoteSession,
    RuntimeClient,
)
from marionette.config import ConfiguredRuntime, PolicyRule, WorkspaceConfig
from marionette.executors import (
    Executor,
    LocalPython,
    MicrosandboxPython,
    ModalPython,
    Pyodide,
    RemotePython,
    SpritePython,
)
from marionette.mcp_server import create_mcp_server
from marionette.pool import SessionPool
from marionette.production import (
    AuditLog,
    AuditSink,
    BoundaryPolicyDeniedError,
    JsonlAuditSink,
    LoggingAuditSink,
    OpenTelemetryAuditSink,
    PolicyDecision,
    PolicyDeniedError,
    call_budget_middleware,
    check_runtime_health,
    opentelemetry_middleware,
    policy_middleware,
)
from marionette.redis_storage import RedisStorage
from marionette.results import ErrorInfo, RunError, RunEvent, RunResult, RunStream, collect_events
from marionette.runtime import Runtime
from marionette.sandbox import Sandbox
from marionette.satellite import SatelliteServer
from marionette.session import Session, SessionBusyError, SessionClosedError
from marionette.storage import FileStorage, Storage
from marionette.tool_config import ToolConfig
from marionette.tools import (
    CLICommand,
    CLIToolProvider,
    HTTPEndpoint,
    HTTPToolProvider,
    MCPToolProvider,
    PythonToolProvider,
    ToolMiddleware,
    ToolProvider,
    tool,
)
from marionette.workflows import LayeredWorkflowStore

# Standard library-logging convention: emit nothing unless the host configures handlers.
logging.getLogger(__name__).addHandler(logging.NullHandler())

__all__ = [
    "AgentSession",
    "ApprovalManager",
    "ApprovalRequest",
    "ApprovalRequiredError",
    "AuditLog",
    "AuditSink",
    "BoundaryMiddleware",
    "BoundaryPolicyDeniedError",
    "CLICommand",
    "CLIToolProvider",
    "CodeExecutionTool",
    "ConfiguredRuntime",
    "ErrorInfo",
    "Executor",
    "FileStorage",
    "HTTPEndpoint",
    "HTTPToolProvider",
    "JsonlAuditSink",
    "LayeredWorkflowStore",
    "LocalPython",
    "LoggingAuditSink",
    "MCPToolProvider",
    "MicrosandboxPython",
    "ModalPython",
    "OpenTelemetryAuditSink",
    "OutputBudget",
    "PolicyDecision",
    "PolicyDeniedError",
    "PolicyRule",
    "Pyodide",
    "PythonToolProvider",
    "RedisStorage",
    "RemotePython",
    "RemoteRuntimeError",
    "RemoteRuntimeUnauthorizedError",
    "RemoteSession",
    "ResetSessionTool",
    "RunError",
    "RunEvent",
    "RunResult",
    "RunStream",
    "Runtime",
    "RuntimeClient",
    "Sandbox",
    "SatelliteServer",
    "Session",
    "SessionBusyError",
    "SessionClosedError",
    "SessionPool",
    "SpritePython",
    "Storage",
    "ToolConfig",
    "ToolMiddleware",
    "ToolProvider",
    "WorkspaceConfig",
    "agent_instructions",
    "call_budget_middleware",
    "check_runtime_health",
    "collect_events",
    "create_mcp_server",
    "opentelemetry_middleware",
    "policy_middleware",
    "tool",
]
