from __future__ import annotations

import ast
import builtins
import hashlib
import importlib
import json
import re
import shutil
import threading
from collections.abc import Callable, Sequence
from contextlib import AbstractContextManager, nullcontext
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, ClassVar, Protocol, runtime_checkable

from marionette._locks import file_lock as _file_lock
from marionette.wire import normalize_value

_RESERVED_WORKFLOW_NAMES = {
    "call",
    "create",
    "delete",
    "get",
    "history",
    "import_workflow",
    "invoke",
    "export",
    "list",
    "refresh",
    "search",
    "update",
}
_TOKEN_RE = re.compile(r"[a-z0-9_]+")


@dataclass(frozen=True, slots=True)
class Workflow:
    name: str
    source: str
    description: str
    created_at: str
    input_schema: dict[str, Any]
    output_schema: dict[str, Any]
    version: int = 1
    tags: tuple[str, ...] = ()
    provenance: dict[str, Any] | None = None

    @classmethod
    def from_source(
        cls,
        *,
        name: str,
        source: str,
        description: str = "",
        tags: Sequence[str] = (),
        version: int = 1,
        created_at: str | None = None,
        provenance: dict[str, Any] | None = None,
        validate_name: bool = True,
    ) -> Workflow:
        if validate_name:
            _validate_new_workflow_name(name)
        elif not name.isidentifier() or name.startswith("_"):
            raise ValueError(f"Invalid workflow name: {name!r}")
        tree = ast.parse(source)
        run = _find_async_run(tree)
        if any(isinstance(node, ast.FunctionDef) and node.name == "run" for node in tree.body):
            raise ValueError("Workflow must define async def run(), not def run()")
        if not description:
            description = ast.get_docstring(tree) or ast.get_docstring(run) or ""
            description = description.strip().splitlines()[0] if description else ""
        workflow = cls(
            name=name,
            source=source,
            description=description,
            created_at=created_at or datetime.now(UTC).isoformat(),
            input_schema=_input_schema(run),
            output_schema=_annotation_schema(run.returns),
            version=version,
            tags=tuple(tags),
            provenance=provenance or {"source": "runtime", "created_by": "agent"},
        )
        # Ensure the public catalog record can cross the worker wire codec so an
        # unserializable literal default (e.g. complex) cannot poison future sessions.
        try:
            normalize_value(workflow.to_dict(include_source=False))
        except (TypeError, ValueError, RecursionError) as exc:
            raise ValueError(
                f"Workflow {name!r} schema contains a value that cannot cross the worker wire: {exc}"
            ) from exc
        return workflow

    def to_dict(self, *, include_source: bool = True) -> dict[str, Any]:
        value = {
            "name": self.name,
            "description": self.description,
            "created_at": self.created_at,
            "input_schema": self.input_schema,
            "output_schema": self.output_schema,
            "version": self.version,
            "tags": list(self.tags),
            "provenance": dict(self.provenance or {}),
        }
        if include_source:
            value["source"] = self.source
        return value


@runtime_checkable
class WorkflowStore(Protocol):
    def save(self, workflow: Workflow) -> None: ...

    def load(self, name: str) -> Workflow | None: ...

    def delete(self, name: str) -> bool: ...

    def list(self) -> builtins.list[Workflow]: ...


type WorkflowChange = Callable[[Workflow | None], Workflow]


def _require_version(name: str, current: Workflow | None, expected: int | None) -> Workflow:
    if current is None:
        raise ValueError(f"Workflow not found: {name}")
    if expected is not None and current.version != expected:
        raise RuntimeError(
            f"Cannot update workflow {name!r}: expected version {expected}, "
            f"current version {current.version}"
        )
    return current


def _checked_replacement(workflow: Workflow, expected: int) -> WorkflowChange:
    def change(current: Workflow | None) -> Workflow:
        _require_version(workflow.name, current, expected)
        return workflow

    return change


def _modify(store: WorkflowStore, name: str, change: WorkflowChange) -> Workflow:
    """Built-in stores apply the change under their own lock or Redis transaction."""
    modify = getattr(store, "modify", None)
    if callable(modify):
        return modify(name, change)

    current = store.load(name)
    updated = change(current)
    if updated is not current:
        checked_save = getattr(store, "save_with_expected_version", None)
        if current is not None and callable(checked_save):
            checked_save(updated, current.version)
        else:
            store.save(updated)
    return updated


class MemoryWorkflowStore:
    def __init__(self) -> None:
        self._workflows: dict[str, Workflow] = {}
        self._history: dict[str, list[Workflow]] = {}
        self._lock = threading.RLock()

    def modify(self, name: str, change: WorkflowChange) -> Workflow:
        with self._lock:
            current = self.load(name)
            updated = change(current)
            if updated is not current:
                self.save(updated)
            return updated

    def save(self, workflow: Workflow) -> None:
        with self._lock:
            self._workflows[workflow.name] = workflow
            versions = [
                item
                for item in self._history.get(workflow.name, [])
                if item.version != workflow.version
            ]
            versions.append(workflow)
            versions.sort(key=lambda item: item.version)
            self._history[workflow.name] = versions

    def save_with_expected_version(self, workflow: Workflow, expected_version: int) -> None:
        self.modify(workflow.name, _checked_replacement(workflow, expected_version))

    def replace(self, workflow: Workflow) -> None:
        with self._lock:
            self.delete(workflow.name)
            self.save(workflow)

    def load(self, name: str) -> Workflow | None:
        return self._workflows.get(name)

    def load_version(self, name: str, version: int) -> Workflow | None:
        for workflow in self._history.get(name, []):
            if workflow.version == version:
                return workflow
        current = self.load(name)
        return current if current is not None and current.version == version else None

    def delete(self, name: str) -> bool:
        with self._lock:
            deleted = self._workflows.pop(name, None) is not None
            self._history.pop(name, None)
            return deleted

    def list(self) -> builtins.list[Workflow]:
        return list(self._workflows.values())

    def history(self, name: str) -> builtins.list[Workflow]:
        current = self.load(name)
        versions = list(self._history.get(name, []))
        if current is not None and all(item.version != current.version for item in versions):
            versions.append(current)
        return sorted(versions, key=lambda item: item.version)


class FileWorkflowStore:
    def __init__(self, directory: str | Path) -> None:
        self.directory = Path(directory).resolve()
        self.directory.mkdir(parents=True, exist_ok=True)
        self._lock_path = self.directory / ".workflow-history.lock"
        self.versions_directory = self.directory / ".versions"
        self.versions_directory.mkdir(parents=True, exist_ok=True)

    def save(self, workflow: Workflow) -> None:
        self._validate_name(workflow.name)
        with _file_lock(self._lock_path):
            self._save_unlocked(workflow)

    def modify(self, name: str, change: WorkflowChange) -> Workflow:
        self._validate_name(name)
        with _file_lock(self._lock_path):
            current = self._load_unlocked(name)
            updated = change(current)
            if updated is not current:
                # A catalog can start as a plain Python file with no archived version.
                if current is not None and not self._source_path(name, current.version).exists():
                    self._archive(current)
                self._save_unlocked(updated)
            return updated

    def save_with_expected_version(self, workflow: Workflow, expected_version: int) -> None:
        self.modify(workflow.name, _checked_replacement(workflow, expected_version))

    def replace(self, workflow: Workflow) -> None:
        self._validate_name(workflow.name)
        with _file_lock(self._lock_path):
            self._delete_unlocked(workflow.name)
            self._save_unlocked(workflow)

    def _save_unlocked(self, workflow: Workflow) -> None:
        (self.directory / f"{workflow.name}.py").write_text(workflow.source)
        (self.directory / f"{workflow.name}.json").write_text(
            json.dumps(_workflow_metadata(workflow), indent=2)
        )
        self._archive(workflow)

    def _source_path(self, name: str, version: int | None) -> Path:
        if version is None:
            return self.directory / f"{name}.py"
        return self.versions_directory / name / f"v{version}.py"

    def _archive(self, workflow: Workflow) -> None:
        path = self._source_path(workflow.name, workflow.version)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(workflow.source)
        path.with_suffix(".json").write_text(json.dumps(_workflow_metadata(workflow), indent=2))

    def load(self, name: str, version: int | None = None) -> Workflow | None:
        self._validate_name(name)
        # A publisher creates the lock before the first source file.
        if not self._source_path(name, version).exists():
            return None
        with self._read_lock():
            return self._load_unlocked(name, version)

    def _read_lock(self) -> AbstractContextManager[None]:
        # A read-only catalog of Python files has no publisher or lock file.
        # Published source and metadata must be read under the same lock.
        if self._lock_path.exists():
            return _file_lock(self._lock_path, shared=True)
        return nullcontext()

    def _load_unlocked(self, name: str, version: int | None = None) -> Workflow | None:
        path = self._source_path(name, version)
        if not path.exists():
            return None
        metadata = self._load_metadata(name, version=version)
        return Workflow.from_source(
            name=name,
            source=path.read_text(),
            description=str(metadata.get("description") or ""),
            tags=list(metadata.get("tags") or ()),
            version=int(metadata.get("version") or 1),
            created_at=str(metadata.get("created_at")) if metadata.get("created_at") else None,
            provenance=dict(
                metadata.get("provenance") or {"source": "file", "created_by": "unknown"}
            ),
            validate_name=False,
        )

    def delete(self, name: str) -> bool:
        self._validate_name(name)
        with _file_lock(self._lock_path):
            path = self.directory / f"{name}.py"
            metadata_path = self.directory / f"{name}.json"
            if not path.exists() and not metadata_path.exists():
                return False
            self._delete_unlocked(name)
            return True

    def _delete_unlocked(self, name: str) -> None:
        path = self.directory / f"{name}.py"
        metadata_path = self.directory / f"{name}.json"
        if path.exists():
            path.unlink()
        if metadata_path.exists():
            metadata_path.unlink()
        version_directory = self.versions_directory / name
        if version_directory.exists():
            shutil.rmtree(version_directory)

    def list(self) -> builtins.list[Workflow]:
        workflows: builtins.list[Workflow] = []
        for path in sorted(self.directory.glob("*.py")):
            if path.name.startswith("_"):
                continue
            loaded = self.load(path.stem)
            if loaded is not None:
                workflows.append(loaded)
        return workflows

    def load_version(self, name: str, version: int) -> Workflow | None:
        return self.load(name, version=version)

    def history(self, name: str) -> builtins.list[Workflow]:
        self._validate_name(name)
        with self._read_lock():
            return self._history_unlocked(name)

    def _history_unlocked(self, name: str) -> builtins.list[Workflow]:
        history: list[Workflow] = []
        version_directory = self.versions_directory / name
        if version_directory.exists():
            for path in sorted(version_directory.glob("v*.py"), key=_workflow_version_path_key):
                version = _workflow_version_from_path(path)
                if version is None:
                    continue
                loaded = self._load_unlocked(name, version=version)
                if loaded is not None:
                    history.append(loaded)
        current = self._load_unlocked(name)
        if current is not None and all(item.version != current.version for item in history):
            history.append(current)
        return sorted(history, key=lambda item: item.version)

    def _validate_name(self, name: str) -> None:
        if not name.isidentifier() or name.startswith("_"):
            raise ValueError(f"Invalid workflow name: {name!r}")

    def _load_metadata(self, name: str, *, version: int | None = None) -> dict[str, Any]:
        metadata_path = self._source_path(name, version).with_suffix(".json")
        if not metadata_path.exists():
            return {}
        return json.loads(metadata_path.read_text())


class LayeredWorkflowStore:
    """Combine a read-only approved base WorkflowStore with a writable draft overlay.

    Base workflows cannot be overwritten, updated, or deleted through this store,
    and shadow any overlay entry sharing the same name.
    """

    def __init__(self, *, base: WorkflowStore, overlay: WorkflowStore) -> None:
        self.base = base
        self.overlay = overlay

    @staticmethod
    def _tag(workflow: Workflow, *, tier: str, read_only: bool) -> Workflow:
        provenance = {**(workflow.provenance or {}), "tier": tier, "read_only": read_only}
        return replace(workflow, provenance=provenance)

    def _reject_if_in_base(self, name: str) -> None:
        if self.base.load(name) is not None:
            raise PermissionError(
                f"Workflow {name!r} is read-only in the approved base layer and cannot be modified"
            )

    def save(self, workflow: Workflow) -> None:
        self._reject_if_in_base(workflow.name)
        self.overlay.save(workflow)

    def modify(self, name: str, change: WorkflowChange) -> Workflow:
        self._reject_if_in_base(name)
        return _modify(self.overlay, name, change)

    def save_with_expected_version(self, workflow: Workflow, expected_version: int) -> None:
        self.modify(workflow.name, _checked_replacement(workflow, expected_version))

    def replace(self, workflow: Workflow) -> None:
        self._reject_if_in_base(workflow.name)
        replacer = getattr(self.overlay, "replace", None)
        if callable(replacer):
            replacer(workflow)
            return
        self.overlay.delete(workflow.name)
        self.overlay.save(workflow)

    def load(self, name: str) -> Workflow | None:
        approved = self.base.load(name)
        if approved is not None:
            return self._tag(approved, tier="approved", read_only=True)
        draft = self.overlay.load(name)
        if draft is not None:
            return self._tag(draft, tier="draft", read_only=False)
        return None

    def load_version(self, name: str, version: int) -> Workflow | None:
        base_loader = getattr(self.base, "load_version", None)
        if self.base.load(name) is not None:
            loaded = base_loader(name, version) if callable(base_loader) else self.base.load(name)
            if isinstance(loaded, Workflow) and loaded.version == version:
                return self._tag(loaded, tier="approved", read_only=True)
            return None
        overlay_loader = getattr(self.overlay, "load_version", None)
        if callable(overlay_loader):
            loaded = overlay_loader(name, version)
            if isinstance(loaded, Workflow):
                return self._tag(loaded, tier="draft", read_only=False)
            return None
        current = self.overlay.load(name)
        if current is not None and current.version == version:
            return self._tag(current, tier="draft", read_only=False)
        return None

    def history(self, name: str) -> builtins.list[Workflow]:
        if self.base.load(name) is not None:
            base_history = getattr(self.base, "history", None)
            items = base_history(name) if callable(base_history) else [self.base.load(name)]
            return [
                self._tag(item, tier="approved", read_only=True)
                for item in items
                if isinstance(item, Workflow)
            ]
        overlay_history = getattr(self.overlay, "history", None)
        if callable(overlay_history):
            return [
                self._tag(item, tier="draft", read_only=False)
                for item in overlay_history(name)
                if isinstance(item, Workflow)
            ]
        current = self.overlay.load(name)
        return [] if current is None else [self._tag(current, tier="draft", read_only=False)]

    def delete(self, name: str) -> bool:
        self._reject_if_in_base(name)
        return self.overlay.delete(name)

    def list(self) -> builtins.list[Workflow]:
        merged: dict[str, Workflow] = {}
        for item in self.overlay.list():
            merged[item.name] = self._tag(item, tier="draft", read_only=False)
        for item in self.base.list():
            merged[item.name] = self._tag(item, tier="approved", read_only=True)
        return [merged[name] for name in sorted(merged)]


@runtime_checkable
class WorkflowSearch(Protocol):
    def search(self, query: str, workflows: list[Workflow], *, limit: int) -> list[Workflow]: ...


class KeywordWorkflowSearch:
    """Small deterministic fallback search; embedders/vector stores can replace this."""

    def search(self, query: str, workflows: list[Workflow], *, limit: int) -> list[Workflow]:
        query_tokens = _tokens(query)
        scored: list[tuple[int, Workflow]] = []
        for workflow in workflows:
            haystack = _tokens(f"{workflow.name} {workflow.description} {workflow.source}")
            score = len(query_tokens & haystack)
            if score:
                scored.append((score, workflow))
        scored.sort(key=lambda item: (-item[0], item[1].name))
        return [workflow for _, workflow in scored[:limit]]


@runtime_checkable
class EmbeddingProvider(Protocol):
    @property
    def dimension(self) -> int: ...

    def embed(self, texts: Sequence[str]) -> list[list[float]]: ...

    def embed_query(self, query: str) -> list[float]: ...


@runtime_checkable
class VectorStore(Protocol):
    def get(
        self, *, workflow_name: str, part: str, fingerprint: str
    ) -> builtins.list[float] | None: ...

    def set(
        self, *, workflow_name: str, part: str, fingerprint: str, vector: Sequence[float]
    ) -> None: ...

    def prune(self, valid_keys: builtins.set[tuple[str, str, str]]) -> None: ...

    def list(self) -> builtins.list[dict[str, Any]]: ...


class MemoryVectorStore:
    def __init__(self) -> None:
        self._entries: dict[tuple[str, str, str], builtins.list[float]] = {}

    def get(
        self, *, workflow_name: str, part: str, fingerprint: str
    ) -> builtins.list[float] | None:
        value = self._entries.get((workflow_name, part, fingerprint))
        return None if value is None else list(value)

    def set(
        self, *, workflow_name: str, part: str, fingerprint: str, vector: Sequence[float]
    ) -> None:
        self._entries[(workflow_name, part, fingerprint)] = list(map(float, vector))

    def prune(self, valid_keys: builtins.set[tuple[str, str, str]]) -> None:
        self._entries = {key: value for key, value in self._entries.items() if key in valid_keys}

    def list(self) -> builtins.list[dict[str, Any]]:
        return [
            {
                "workflow_name": name,
                "part": part,
                "fingerprint": fingerprint,
                "vector": list(vector),
            }
            for (name, part, fingerprint), vector in sorted(self._entries.items())
        ]


class FileVectorStore:
    def __init__(self, directory: str | Path) -> None:
        self.directory = Path(directory).resolve()
        self.directory.mkdir(parents=True, exist_ok=True)
        self.path = self.directory / "workflow_vectors.json"

    def get(
        self, *, workflow_name: str, part: str, fingerprint: str
    ) -> builtins.list[float] | None:
        key = _vector_key(workflow_name, part, fingerprint)
        entry = self._load().get(key)
        if entry is None:
            return None
        return list(map(float, entry["vector"]))

    def set(
        self, *, workflow_name: str, part: str, fingerprint: str, vector: Sequence[float]
    ) -> None:
        entries = self._load()
        entries[_vector_key(workflow_name, part, fingerprint)] = {
            "workflow_name": workflow_name,
            "part": part,
            "fingerprint": fingerprint,
            "vector": list(map(float, vector)),
        }
        self._save(entries)

    def prune(self, valid_keys: builtins.set[tuple[str, str, str]]) -> None:
        valid = {_vector_key(*key) for key in valid_keys}
        entries = {key: value for key, value in self._load().items() if key in valid}
        self._save(entries)

    def list(self) -> builtins.list[dict[str, Any]]:
        return [dict(entry) for _, entry in sorted(self._load().items())]

    def _load(self) -> dict[str, dict[str, Any]]:
        if not self.path.exists():
            return {}
        return json.loads(self.path.read_text())

    def _save(self, entries: dict[str, dict[str, Any]]) -> None:
        self.path.write_text(json.dumps(entries, indent=2, sort_keys=True))


class EmbeddingWorkflowSearch:
    def __init__(
        self,
        *,
        embedder: EmbeddingProvider,
        description_weight: float = 0.7,
        source_weight: float = 0.3,
        vector_store: VectorStore | None = None,
    ) -> None:
        if description_weight < 0 or source_weight < 0:
            raise ValueError("Embedding search weights must be non-negative")
        if description_weight == 0 and source_weight == 0:
            raise ValueError("At least one embedding search weight must be positive")
        self.embedder = embedder
        self.description_weight = description_weight
        self.source_weight = source_weight
        self.vector_store = vector_store

    def search(self, query: str, workflows: list[Workflow], *, limit: int) -> list[Workflow]:
        if not workflows or limit <= 0:
            return []
        query_vector = self.embedder.embed_query(query)
        description_vectors = [
            self._workflow_vector(workflow, part="description", text=workflow.description)
            for workflow in workflows
        ]
        source_vectors = [
            self._workflow_vector(workflow, part="source", text=workflow.source)
            for workflow in workflows
        ]
        self._prune_cache(workflows)
        scored = []
        for workflow, description_vector, source_vector in zip(
            workflows,
            description_vectors,
            source_vectors,
            strict=True,
        ):
            score = self.description_weight * cosine_similarity(
                query_vector, description_vector
            ) + self.source_weight * cosine_similarity(query_vector, source_vector)
            scored.append((score, workflow))
        scored.sort(key=lambda item: (-item[0], item[1].name))
        return [workflow for score, workflow in scored[:limit] if score > 0]

    def _workflow_vector(self, workflow: Workflow, *, part: str, text: str) -> list[float]:
        fingerprint = _fingerprint(text)
        if self.vector_store is not None:
            cached = self.vector_store.get(
                workflow_name=workflow.name, part=part, fingerprint=fingerprint
            )
            if cached is not None and len(cached) == self.embedder.dimension:
                return cached
        vector = self.embedder.embed([text])[0]
        if self.vector_store is not None:
            self.vector_store.set(
                workflow_name=workflow.name,
                part=part,
                fingerprint=fingerprint,
                vector=vector,
            )
        return vector

    def _prune_cache(self, workflows: list[Workflow]) -> None:
        if self.vector_store is None:
            return
        valid_keys: set[tuple[str, str, str]] = set()
        for workflow in workflows:
            valid_keys.add((workflow.name, "description", _fingerprint(workflow.description)))
            valid_keys.add((workflow.name, "source", _fingerprint(workflow.source)))
        self.vector_store.prune(valid_keys)


class SentenceTransformerEmbedder:
    MODEL_ALIASES: ClassVar[dict[str, str]] = {
        "bge-small": "BAAI/bge-small-en-v1.5",
        "bge-base": "BAAI/bge-base-en-v1.5",
    }
    MODEL_DIMENSIONS: ClassVar[dict[str, int]] = {
        "BAAI/bge-small-en-v1.5": 384,
        "BAAI/bge-base-en-v1.5": 768,
    }
    QUERY_INSTRUCTION: ClassVar[str] = "Represent this sentence for searching relevant passages: "

    def __init__(self, model_name: str = "bge-small") -> None:
        self.model_name = self.MODEL_ALIASES.get(model_name, model_name)
        self._model: Any | None = None

    @property
    def dimension(self) -> int:
        return self.MODEL_DIMENSIONS.get(self.model_name, len(self.embed_query("dimension probe")))

    def embed(self, texts: Sequence[str]) -> list[list[float]]:
        embeddings = self._load_model().encode(list(texts), normalize_embeddings=True)
        return [list(map(float, embedding)) for embedding in embeddings]

    def embed_query(self, query: str) -> list[float]:
        return self.embed([self.QUERY_INSTRUCTION + query])[0]

    def _load_model(self) -> Any:
        if self._model is None:
            try:
                module = importlib.import_module("sentence_transformers")
            except ImportError as exc:
                raise ImportError(
                    "SentenceTransformerEmbedder requires the semantic extra: "
                    "pip install 'marionette[semantic]'"
                ) from exc
            self._model = module.SentenceTransformer(self.model_name)
        return self._model


def _next_version(current: Workflow, definition: Workflow) -> Workflow:
    return replace(
        definition,
        version=current.version + 1,
        created_at=current.created_at,
        provenance={**(current.provenance or {}), "updated_at": datetime.now(UTC).isoformat()},
    )


class WorkflowLibrary:
    def __init__(self, *, store: WorkflowStore, search: WorkflowSearch | None = None) -> None:
        self.store = store
        self.search_index = search or KeywordWorkflowSearch()

    def create(
        self,
        *,
        name: str,
        source: str,
        description: str = "",
        tags: Sequence[str] = (),
    ) -> dict[str, Any]:
        """Publish the full definition, reusing the current version on identical retries."""
        definition = Workflow.from_source(
            name=name, source=source, description=description, tags=tags
        )

        def publish(current: Workflow | None) -> Workflow:
            if current is None:
                return definition
            if (
                definition.source == current.source
                and definition.description == current.description
                and definition.tags == current.tags
            ):
                return current
            return _next_version(current, definition)

        return _modify(self.store, name, publish).to_dict(include_source=False)

    def update(
        self,
        name: str,
        *,
        source: str | None = None,
        description: str | None = None,
        tags: Sequence[str] | None = None,
        expected_version: int | None = None,
    ) -> dict[str, Any]:
        def revise(current: Workflow | None) -> Workflow:
            previous = _require_version(name, current, expected_version)
            definition = Workflow.from_source(
                name=name,
                source=source if source is not None else previous.source,
                description=description if description is not None else previous.description,
                tags=tags if tags is not None else previous.tags,
            )
            return _next_version(previous, definition)

        return _modify(self.store, name, revise).to_dict(include_source=False)

    def get(self, name: str) -> dict[str, Any] | None:
        workflow = self.store.load(name)
        return None if workflow is None else workflow.to_dict(include_source=True)

    def delete(self, name: str) -> bool:
        return self.store.delete(name)

    def history(self, name: str) -> builtins.list[dict[str, Any]]:
        history = _store_history(self.store, name)
        return [_workflow_history_entry(workflow) for workflow in history]

    def export(self, name: str, *, version: int | None = None) -> dict[str, Any]:
        workflow = (
            _store_load_version(self.store, name, version)
            if version is not None
            else self.store.load(name)
        )
        if workflow is None:
            suffix = f" version {version}" if version is not None else ""
            raise ValueError(f"Workflow not found: {name}{suffix}")
        exported = workflow.to_dict(include_source=True)
        exported["source_hash"] = _fingerprint(workflow.source)
        exported["exported_at"] = datetime.now(UTC).isoformat()
        return exported

    def import_workflow(self, record: dict[str, Any], *, overwrite: bool = False) -> dict[str, Any]:
        name = str(record["name"])
        current = self.store.load(name)
        if current is not None and not overwrite:
            raise FileExistsError(f"Workflow already exists: {name}")
        workflow = Workflow.from_source(
            name=name,
            source=str(record["source"]),
            description=str(record.get("description") or ""),
            tags=list(record.get("tags") or ()),
            version=int(record.get("version") or 1),
            created_at=str(record.get("created_at")) if record.get("created_at") else None,
            provenance=dict(
                record.get("provenance") or {"source": "import", "created_by": "operator"}
            ),
        )
        if current is not None and overwrite:
            replace = getattr(self.store, "replace", None)
            if callable(replace):
                replace(workflow)
            else:
                self.store.delete(name)
                self.store.save(workflow)
        else:
            self.store.save(workflow)
        return workflow.to_dict(include_source=False)

    def list(self) -> builtins.list[dict[str, Any]]:
        return [workflow.to_dict(include_source=False) for workflow in self.store.list()]

    def search(self, query: str, *, limit: int = 5) -> builtins.list[dict[str, Any]]:
        return [
            workflow.to_dict(include_source=False)
            for workflow in self.search_index.search(query, self.store.list(), limit=limit)
        ]


def _find_async_run(tree: ast.Module) -> ast.AsyncFunctionDef:
    for node in tree.body:
        if isinstance(node, ast.AsyncFunctionDef) and node.name == "run":
            return node
    raise ValueError("Workflow must define async def run()")


def _input_schema(run: ast.AsyncFunctionDef) -> dict[str, Any]:
    properties: dict[str, Any] = {}
    required: list[str] = []
    positional = list(run.args.posonlyargs) + list(run.args.args)
    defaults = list(run.args.defaults)
    defaults_by_name: dict[str, ast.expr] = {}
    if defaults:
        for arg, default in zip(positional[-len(defaults) :], defaults, strict=True):
            defaults_by_name[arg.arg] = default
    for arg in positional:
        schema = _annotation_schema(arg.annotation)
        if arg.arg in defaults_by_name:
            schema["default"] = ast.literal_eval(defaults_by_name[arg.arg])
        else:
            required.append(arg.arg)
        properties[arg.arg] = schema
    return {"type": "object", "properties": properties, "required": required}


def _annotation_schema(annotation: ast.expr | None) -> dict[str, Any]:
    if annotation is None:
        return {"type": "string"}
    name = _annotation_name(annotation)
    return {
        "str": {"type": "string"},
        "int": {"type": "integer"},
        "float": {"type": "number"},
        "bool": {"type": "boolean"},
        "dict": {"type": "object"},
        "list": {"type": "array"},
    }.get(name, {"type": "string"})


def _annotation_name(annotation: ast.expr) -> str:
    if isinstance(annotation, ast.Name):
        return annotation.id
    if isinstance(annotation, ast.Subscript):
        return _annotation_name(annotation.value)
    if isinstance(annotation, ast.Attribute):
        return annotation.attr
    return ""


def _tokens(text: str) -> set[str]:
    return set(_TOKEN_RE.findall(text.lower()))


def _workflow_metadata(workflow: Workflow) -> dict[str, Any]:
    return {
        "description": workflow.description,
        "created_at": workflow.created_at,
        "version": workflow.version,
        "tags": list(workflow.tags),
        "provenance": workflow.provenance or {},
    }


def _workflow_version_from_path(path: Path) -> int | None:
    match = re.fullmatch(r"v([0-9]+)\.py", path.name)
    return int(match.group(1)) if match else None


def _workflow_version_path_key(path: Path) -> int:
    version = _workflow_version_from_path(path)
    return version if version is not None else -1


def _store_history(store: WorkflowStore, name: str) -> list[Workflow]:
    history = getattr(store, "history", None)
    if callable(history):
        return list(history(name))
    current = store.load(name)
    return [] if current is None else [current]


def _store_load_version(store: WorkflowStore, name: str, version: int | None) -> Workflow | None:
    if version is None:
        return store.load(name)
    load_version = getattr(store, "load_version", None)
    if callable(load_version):
        return load_version(name, version)
    current = store.load(name)
    return current if current is not None and current.version == version else None


def _workflow_history_entry(workflow: Workflow) -> dict[str, Any]:
    value = workflow.to_dict(include_source=False)
    value["source_hash"] = _fingerprint(workflow.source)
    return value


def _validate_new_workflow_name(name: str) -> None:
    if not name.isidentifier() or name.startswith("_"):
        raise ValueError(f"Invalid workflow name: {name!r}")
    if name in _RESERVED_WORKFLOW_NAMES:
        raise ValueError(f"Reserved workflow name: {name!r}")


def _fingerprint(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def _vector_key(workflow_name: str, part: str, fingerprint: str) -> str:
    return f"{workflow_name}:{part}:{fingerprint}"


def cosine_similarity(left: Sequence[float], right: Sequence[float]) -> float:
    if len(left) != len(right):
        raise ValueError(f"Embedding dimensions differ: {len(left)} != {len(right)}")
    dot = sum(a * b for a, b in zip(left, right, strict=True))
    left_norm = sum(a * a for a in left) ** 0.5
    right_norm = sum(b * b for b in right) ** 0.5
    if left_norm == 0 or right_norm == 0:
        return 0.0
    return dot / (left_norm * right_norm)
