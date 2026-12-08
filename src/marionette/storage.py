from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path
from typing import Literal, Protocol, runtime_checkable

from marionette.approvals import FileApprovalStore
from marionette.artifacts import ArtifactStore, FileArtifactStore
from marionette.dependencies import DependencyManager, DependencyStore, FileDependencyStore
from marionette.workflows import (
    FileVectorStore,
    FileWorkflowStore,
    VectorStore,
    WorkflowLibrary,
    WorkflowSearch,
    WorkflowStore,
)

_WORKSPACE_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")


@runtime_checkable
class Storage(Protocol):
    @property
    def workspace_id(self) -> str: ...

    def artifact_store(self) -> ArtifactStore: ...

    def workflow_library(self) -> WorkflowLibrary: ...

    def vector_store(self) -> VectorStore: ...

    def dependency_manager(self) -> DependencyManager: ...


@dataclass(frozen=True, slots=True)
class FileStorage:
    root: Path | str
    workspace_id: str = "default"
    allow_runtime_deps: bool = False
    layout: Literal["workspace", "flat"] = "workspace"

    def __post_init__(self) -> None:
        workspace_id = _validate_workspace_id(self.workspace_id)
        if self.layout not in {"workspace", "flat"}:
            raise ValueError("layout must be 'workspace' or 'flat'")
        if self.layout == "flat" and workspace_id != "default":
            raise ValueError("flat file storage layout only supports the default workspace_id")
        root = Path(self.root).resolve()
        object.__setattr__(self, "root", root)
        object.__setattr__(self, "workspace_id", workspace_id)
        self.workspace_path.mkdir(parents=True, exist_ok=True)
        self.artifacts_path.mkdir(parents=True, exist_ok=True)
        self.workflows_path.mkdir(parents=True, exist_ok=True)
        self.deps_path.mkdir(parents=True, exist_ok=True)
        self.vector_path.mkdir(parents=True, exist_ok=True)
        self.approvals_path.mkdir(parents=True, exist_ok=True)

    @property
    def workspace_path(self) -> Path:
        if self.layout == "flat" and self.workspace_id == "default":
            return Path(self.root)
        return Path(self.root) / "workspaces" / self.workspace_id

    @property
    def artifacts_path(self) -> Path:
        return self.workspace_path / "artifacts"

    @property
    def workflows_path(self) -> Path:
        return self.workspace_path / "workflows"

    @property
    def deps_path(self) -> Path:
        if self.layout == "flat" and self.workspace_id == "default":
            return Path(self.root)
        return self.workspace_path / "deps"

    @property
    def vector_path(self) -> Path:
        return self.workspace_path / "vectors"

    @property
    def approvals_path(self) -> Path:
        return self.workspace_path / "approvals"

    def artifact_store(self) -> FileArtifactStore:
        return FileArtifactStore(self.artifacts_path)

    def workflow_store(self) -> WorkflowStore:
        return FileWorkflowStore(self.workflows_path)

    def workflow_library(self, *, search: WorkflowSearch | None = None) -> WorkflowLibrary:
        return WorkflowLibrary(store=self.workflow_store(), search=search)

    def dependency_store(self) -> DependencyStore:
        return FileDependencyStore(self.deps_path)

    def dependency_manager(self) -> DependencyManager:
        return DependencyManager(
            store=self.dependency_store(), allow_runtime=self.allow_runtime_deps
        )

    def vector_store(self) -> FileVectorStore:
        return FileVectorStore(self.vector_path)

    def approval_store(self) -> FileApprovalStore:
        return FileApprovalStore(self.approvals_path)


def _validate_workspace_id(workspace_id: str) -> str:
    if not _WORKSPACE_ID_RE.match(workspace_id):
        raise ValueError(
            "workspace_id must be a non-empty path-safe identifier containing only "
            "letters, numbers, '.', '_' and '-'"
        )
    if workspace_id in {".", ".."}:
        raise ValueError("workspace_id must not be '.' or '..'")
    return workspace_id
