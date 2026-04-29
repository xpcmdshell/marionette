from __future__ import annotations

import ast
import hashlib
import json
import re
from dataclasses import dataclass
from datetime import UTC, datetime
from collections.abc import Sequence
from pathlib import Path
from typing import Any, Protocol, runtime_checkable


_RESERVED_WORKFLOW_NAMES = {
    "call",
    "create",
    "delete",
    "get",
    "invoke",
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
    ) -> Workflow:
        if not name.isidentifier() or name.startswith("_"):
            raise ValueError(f"Invalid workflow name: {name!r}")
        if name in _RESERVED_WORKFLOW_NAMES:
            raise ValueError(f"Reserved workflow name: {name!r}")
        tree = ast.parse(source)
        run = _find_async_run(tree)
        if any(isinstance(node, ast.FunctionDef) and node.name == "run" for node in tree.body):
            raise ValueError("Workflow must define async def run(), not def run()")
        if not description:
            description = ast.get_docstring(tree) or ast.get_docstring(run) or ""
            description = description.strip().splitlines()[0] if description else ""
        return cls(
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
    def save(self, workflow: Workflow) -> None:
        ...

    def load(self, name: str) -> Workflow | None:
        ...

    def delete(self, name: str) -> bool:
        ...

    def list(self) -> list[Workflow]:
        ...


class MemoryWorkflowStore:
    def __init__(self) -> None:
        self._workflows: dict[str, Workflow] = {}

    def save(self, workflow: Workflow) -> None:
        self._workflows[workflow.name] = workflow

    def load(self, name: str) -> Workflow | None:
        return self._workflows.get(name)

    def delete(self, name: str) -> bool:
        return self._workflows.pop(name, None) is not None

    def list(self) -> list[Workflow]:
        return list(self._workflows.values())


class FileWorkflowStore:
    def __init__(self, directory: str | Path) -> None:
        self.directory = Path(directory).resolve()
        self.directory.mkdir(parents=True, exist_ok=True)

    def save(self, workflow: Workflow) -> None:
        self._validate_name(workflow.name)
        (self.directory / f"{workflow.name}.py").write_text(workflow.source)
        (self.directory / f"{workflow.name}.json").write_text(
            json.dumps(
                {
                    "description": workflow.description,
                    "created_at": workflow.created_at,
                    "version": workflow.version,
                    "tags": list(workflow.tags),
                    "provenance": workflow.provenance or {},
                },
                indent=2,
            )
        )

    def load(self, name: str) -> Workflow | None:
        self._validate_name(name)
        path = self.directory / f"{name}.py"
        if not path.exists():
            return None
        metadata = self._load_metadata(name)
        return Workflow.from_source(
            name=name,
            source=path.read_text(),
            description=str(metadata.get("description") or ""),
            tags=list(metadata.get("tags") or ()),
            version=int(metadata.get("version") or 1),
            created_at=str(metadata.get("created_at")) if metadata.get("created_at") else None,
            provenance=dict(metadata.get("provenance") or {"source": "file", "created_by": "unknown"}),
        )

    def delete(self, name: str) -> bool:
        self._validate_name(name)
        path = self.directory / f"{name}.py"
        metadata_path = self.directory / f"{name}.json"
        if not path.exists() and not metadata_path.exists():
            return False
        if path.exists():
            path.unlink()
        if metadata_path.exists():
            metadata_path.unlink()
        return True

    def list(self) -> list[Workflow]:
        workflows: list[Workflow] = []
        for path in sorted(self.directory.glob("*.py")):
            if path.name.startswith("_"):
                continue
            loaded = self.load(path.stem)
            if loaded is not None:
                workflows.append(loaded)
        return workflows

    def _validate_name(self, name: str) -> None:
        if not name.isidentifier() or name in _RESERVED_WORKFLOW_NAMES:
            raise ValueError(f"Invalid workflow name: {name!r}")

    def _load_metadata(self, name: str) -> dict[str, Any]:
        metadata_path = self.directory / f"{name}.json"
        if not metadata_path.exists():
            return {}
        return json.loads(metadata_path.read_text())


@runtime_checkable
class WorkflowSearch(Protocol):
    def search(self, query: str, workflows: list[Workflow], *, limit: int) -> list[Workflow]:
        ...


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
    def dimension(self) -> int:
        ...

    def embed(self, texts: Sequence[str]) -> list[list[float]]:
        ...

    def embed_query(self, query: str) -> list[float]:
        ...


@runtime_checkable
class VectorStore(Protocol):
    def get(self, *, workflow_name: str, part: str, fingerprint: str) -> list[float] | None:
        ...

    def set(self, *, workflow_name: str, part: str, fingerprint: str, vector: Sequence[float]) -> None:
        ...

    def prune(self, valid_keys: set[tuple[str, str, str]]) -> None:
        ...

    def list(self) -> list[dict[str, Any]]:
        ...


class MemoryVectorStore:
    def __init__(self) -> None:
        self._entries: dict[tuple[str, str, str], list[float]] = {}

    def get(self, *, workflow_name: str, part: str, fingerprint: str) -> list[float] | None:
        value = self._entries.get((workflow_name, part, fingerprint))
        return None if value is None else list(value)

    def set(self, *, workflow_name: str, part: str, fingerprint: str, vector: Sequence[float]) -> None:
        self._entries[(workflow_name, part, fingerprint)] = list(map(float, vector))

    def prune(self, valid_keys: set[tuple[str, str, str]]) -> None:
        self._entries = {key: value for key, value in self._entries.items() if key in valid_keys}

    def list(self) -> list[dict[str, Any]]:
        return [
            {"workflow_name": name, "part": part, "fingerprint": fingerprint, "vector": list(vector)}
            for (name, part, fingerprint), vector in sorted(self._entries.items())
        ]


class FileVectorStore:
    def __init__(self, directory: str | Path) -> None:
        self.directory = Path(directory).resolve()
        self.directory.mkdir(parents=True, exist_ok=True)
        self.path = self.directory / "workflow_vectors.json"

    def get(self, *, workflow_name: str, part: str, fingerprint: str) -> list[float] | None:
        key = _vector_key(workflow_name, part, fingerprint)
        entry = self._load().get(key)
        if entry is None:
            return None
        return list(map(float, entry["vector"]))

    def set(self, *, workflow_name: str, part: str, fingerprint: str, vector: Sequence[float]) -> None:
        entries = self._load()
        entries[_vector_key(workflow_name, part, fingerprint)] = {
            "workflow_name": workflow_name,
            "part": part,
            "fingerprint": fingerprint,
            "vector": list(map(float, vector)),
        }
        self._save(entries)

    def prune(self, valid_keys: set[tuple[str, str, str]]) -> None:
        valid = {_vector_key(*key) for key in valid_keys}
        entries = {key: value for key, value in self._load().items() if key in valid}
        self._save(entries)

    def list(self) -> list[dict[str, Any]]:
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
            self._workflow_vector(workflow, part="description", text=workflow.description) for workflow in workflows
        ]
        source_vectors = [self._workflow_vector(workflow, part="source", text=workflow.source) for workflow in workflows]
        self._prune_cache(workflows)
        scored = []
        for workflow, description_vector, source_vector in zip(
            workflows,
            description_vectors,
            source_vectors,
            strict=True,
        ):
            score = (
                self.description_weight * cosine_similarity(query_vector, description_vector)
                + self.source_weight * cosine_similarity(query_vector, source_vector)
            )
            scored.append((score, workflow))
        scored.sort(key=lambda item: (-item[0], item[1].name))
        return [workflow for score, workflow in scored[:limit] if score > 0]

    def _workflow_vector(self, workflow: Workflow, *, part: str, text: str) -> list[float]:
        fingerprint = _fingerprint(text)
        if self.vector_store is not None:
            cached = self.vector_store.get(workflow_name=workflow.name, part=part, fingerprint=fingerprint)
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
    MODEL_ALIASES = {
        "bge-small": "BAAI/bge-small-en-v1.5",
        "bge-base": "BAAI/bge-base-en-v1.5",
    }
    MODEL_DIMENSIONS = {
        "BAAI/bge-small-en-v1.5": 384,
        "BAAI/bge-base-en-v1.5": 768,
    }
    QUERY_INSTRUCTION = "Represent this sentence for searching relevant passages: "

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
                from sentence_transformers import SentenceTransformer
            except ImportError as exc:
                raise ImportError(
                    "SentenceTransformerEmbedder requires the semantic extra: "
                    "pip install 'marionette[semantic]'"
                ) from exc
            self._model = SentenceTransformer(self.model_name)
        return self._model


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
        workflow = Workflow.from_source(name=name, source=source, description=description, tags=tags)
        self.store.save(workflow)
        return workflow.to_dict(include_source=False)

    def update(
        self,
        name: str,
        *,
        source: str | None = None,
        description: str | None = None,
        tags: Sequence[str] | None = None,
    ) -> dict[str, Any]:
        current = self.store.load(name)
        if current is None:
            raise ValueError(f"Workflow not found: {name}")
        updated = Workflow.from_source(
            name=name,
            source=source if source is not None else current.source,
            description=description if description is not None else current.description,
            tags=tags if tags is not None else current.tags,
            version=current.version + 1,
            created_at=current.created_at,
            provenance={**(current.provenance or {}), "updated_at": datetime.now(UTC).isoformat()},
        )
        self.store.save(updated)
        return updated.to_dict(include_source=False)

    def get(self, name: str) -> dict[str, Any] | None:
        workflow = self.store.load(name)
        return None if workflow is None else workflow.to_dict(include_source=True)

    def delete(self, name: str) -> bool:
        return self.store.delete(name)

    def list(self) -> list[dict[str, Any]]:
        return [workflow.to_dict(include_source=False) for workflow in self.store.list()]

    def search(self, query: str, *, limit: int = 5) -> list[dict[str, Any]]:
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
