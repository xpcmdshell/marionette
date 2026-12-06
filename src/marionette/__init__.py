from __future__ import annotations

import logging

from marionette.agent_tool import CodeExecutionTool
from marionette.artifacts import ArtifactStore, FileArtifactStore, MemoryArtifactStore
from marionette.boundary import BoundaryContext, BoundaryMiddleware, BoundaryRequest, BoundaryResult
from marionette.client import RuntimeClient
from marionette.dependencies import (
    DependencyManager,
    DependencyStore,
    FileDependencyStore,
    MemoryDependencyStore,
)
from marionette.executors.base import Executor, WorkerConnection
from marionette.executors.deno import Pyodide
from marionette.executors.local import LocalPython
from marionette.executors.microsandbox import MicrosandboxPython
from marionette.executors.modal import ModalPython
from marionette.executors.remote import ContainerRunPlan, RemotePython
from marionette.executors.sprite import SpritePython
from marionette.mcp_server import create_mcp_server
from marionette.production import (
    AuditLog,
    BoundaryPolicyDeniedError,
    PolicyDecision,
    PolicyDeniedError,
    boundary_policy_middleware,
    check_runtime_health,
    policy_middleware,
)
from marionette.redis_storage import RedisStorage
from marionette.results import ErrorInfo, RunError, RunEvent, RunResult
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
    ToolContext,
    ToolMiddleware,
    ToolProvider,
    ToolRequest,
    ToolResult,
    ToolSpec,
    load_tool_providers,
)
from marionette.workflows import (
    EmbeddingProvider,
    EmbeddingWorkflowSearch,
    FileVectorStore,
    FileWorkflowStore,
    KeywordWorkflowSearch,
    MemoryVectorStore,
    MemoryWorkflowStore,
    SentenceTransformerEmbedder,
    VectorStore,
    Workflow,
    WorkflowLibrary,
    WorkflowSearch,
    WorkflowStore,
)

# Standard library-logging convention: emit nothing unless the host configures handlers.
logging.getLogger(__name__).addHandler(logging.NullHandler())

__all__ = [
    "ArtifactStore",
    "AuditLog",
    "BoundaryContext",
    "BoundaryMiddleware",
    "BoundaryPolicyDeniedError",
    "BoundaryRequest",
    "BoundaryResult",
    "CLICommand",
    "CLIToolProvider",
    "CodeExecutionTool",
    "ContainerRunPlan",
    "DependencyManager",
    "DependencyStore",
    "EmbeddingProvider",
    "EmbeddingWorkflowSearch",
    "ErrorInfo",
    "Executor",
    "FileArtifactStore",
    "FileDependencyStore",
    "FileStorage",
    "FileVectorStore",
    "FileWorkflowStore",
    "HTTPEndpoint",
    "HTTPToolProvider",
    "KeywordWorkflowSearch",
    "LocalPython",
    "MCPToolProvider",
    "MemoryArtifactStore",
    "MemoryDependencyStore",
    "MemoryVectorStore",
    "MemoryWorkflowStore",
    "MicrosandboxPython",
    "ModalPython",
    "PolicyDecision",
    "PolicyDeniedError",
    "Pyodide",
    "PythonToolProvider",
    "RedisStorage",
    "RemotePython",
    "RunError",
    "RunEvent",
    "RunResult",
    "Runtime",
    "RuntimeClient",
    "Sandbox",
    "SatelliteServer",
    "SentenceTransformerEmbedder",
    "Session",
    "SessionBusyError",
    "SessionClosedError",
    "SpritePython",
    "Storage",
    "ToolConfig",
    "ToolContext",
    "ToolMiddleware",
    "ToolProvider",
    "ToolRequest",
    "ToolResult",
    "ToolSpec",
    "VectorStore",
    "WorkerConnection",
    "Workflow",
    "WorkflowLibrary",
    "WorkflowSearch",
    "WorkflowStore",
    "boundary_policy_middleware",
    "check_runtime_health",
    "create_mcp_server",
    "load_tool_providers",
    "policy_middleware",
]
