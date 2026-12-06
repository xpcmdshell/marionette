from __future__ import annotations

from collections.abc import Sequence

from marionette import FileStorage
from marionette.workflows import (
    EmbeddingWorkflowSearch,
    FileVectorStore,
    FileWorkflowStore,
    MemoryWorkflowStore,
    WorkflowLibrary,
)


class TopicEmbedder:
    @property
    def dimension(self) -> int:
        return 2

    def embed(self, texts: Sequence[str]) -> list[list[float]]:
        return [self._embed(text) for text in texts]

    def embed_query(self, query: str) -> list[float]:
        return self._embed(query)

    def _embed(self, text: str) -> list[float]:
        lowered = text.lower()
        if any(word in lowered for word in ("incident", "outage", "postmortem", "handoff")):
            return [1.0, 0.0]
        if any(word in lowered for word in ("invoice", "billing", "payment")):
            return [0.0, 1.0]
        return [0.0, 0.0]


def test_workflow_search_uses_embedding_similarity_not_keyword_overlap() -> None:
    library = WorkflowLibrary(
        store=MemoryWorkflowStore(),
        search=EmbeddingWorkflowSearch(embedder=TopicEmbedder()),
    )
    library.create(
        name="postmortem_writer",
        description="Prepare outage retrospectives for service reliability teams",
        source="async def run(service: str) -> str:\n    return service\n",
    )
    library.create(
        name="invoice_exporter",
        description="Export billing records for finance review",
        source="async def run(account: str) -> str:\n    return account\n",
    )

    matches = library.search("incident handoff", limit=1)

    assert [match["name"] for match in matches] == ["postmortem_writer"]


def test_workflow_embedding_vectors_are_cached_across_library_instances(tmp_path) -> None:
    workflows_path = tmp_path / "workflows"
    vector_store = FileVectorStore(tmp_path / "vectors")

    first_embedder = CountingTopicEmbedder()
    first_library = WorkflowLibrary(
        store=FileWorkflowStore(workflows_path),
        search=EmbeddingWorkflowSearch(embedder=first_embedder, vector_store=vector_store),
    )
    first_library.create(
        name="postmortem_writer",
        description="Prepare outage retrospectives for service reliability teams",
        source="async def run(service: str) -> str:\n    return service\n",
    )
    first_library.create(
        name="invoice_exporter",
        description="Export billing records for finance review",
        source="async def run(account: str) -> str:\n    return account\n",
    )

    first_matches = first_library.search("incident handoff", limit=1)

    assert [match["name"] for match in first_matches] == ["postmortem_writer"]
    assert sorted(first_embedder.embedded_texts) == sorted(
        [
            "Prepare outage retrospectives for service reliability teams",
            "async def run(service: str) -> str:\n    return service\n",
            "Export billing records for finance review",
            "async def run(account: str) -> str:\n    return account\n",
        ]
    )

    second_embedder = CountingTopicEmbedder()
    second_library = WorkflowLibrary(
        store=FileWorkflowStore(workflows_path),
        search=EmbeddingWorkflowSearch(
            embedder=second_embedder, vector_store=FileVectorStore(tmp_path / "vectors")
        ),
    )

    second_matches = second_library.search("incident handoff", limit=1)

    assert [match["name"] for match in second_matches] == ["postmortem_writer"]
    assert second_embedder.embedded_texts == []
    assert second_embedder.queries == ["incident handoff"]


def test_workflow_embedding_cache_reindexes_changed_workflows_and_prunes_deleted_workflows(
    tmp_path,
) -> None:
    workflows_path = tmp_path / "workflows"
    vector_store = FileVectorStore(tmp_path / "vectors")
    embedder = CountingTopicEmbedder()
    library = WorkflowLibrary(
        store=FileWorkflowStore(workflows_path),
        search=EmbeddingWorkflowSearch(embedder=embedder, vector_store=vector_store),
    )
    library.create(
        name="incident_handoff",
        description="Prepare incident handoff notes",
        source="async def run(service: str) -> str:\n    return service\n",
    )
    library.create(
        name="invoice_exporter",
        description="Export billing records",
        source="async def run(account: str) -> str:\n    return account\n",
    )
    library.search("incident", limit=2)
    embedder.embedded_texts.clear()

    library.update(
        "incident_handoff",
        description="Prepare urgent outage transfer notes",
        source="async def run(service: str) -> str:\n    return service.upper()\n",
    )
    library.delete("invoice_exporter")

    matches = library.search("handoff", limit=2)

    assert [match["name"] for match in matches] == ["incident_handoff"]
    assert embedder.embedded_texts == [
        "Prepare urgent outage transfer notes",
        "async def run(service: str) -> str:\n    return service.upper()\n",
    ]
    assert sorted(entry["workflow_name"] for entry in vector_store.list()) == [
        "incident_handoff",
        "incident_handoff",
    ]


def test_file_storage_exposes_workspace_scoped_vector_store(tmp_path) -> None:
    storage = FileStorage(tmp_path / "storage", workspace_id="tenant-a")
    embedder = CountingTopicEmbedder()
    library = storage.workflow_library(
        search=EmbeddingWorkflowSearch(embedder=embedder, vector_store=storage.vector_store())
    )
    library.create(
        name="postmortem_writer",
        description="Prepare outage retrospectives",
        source="async def run(service: str) -> str:\n    return service\n",
    )

    assert [match["name"] for match in library.search("incident handoff", limit=1)] == [
        "postmortem_writer"
    ]
    assert (storage.vector_path / "workflow_vectors.json").exists()
    assert FileStorage(tmp_path / "storage", workspace_id="tenant-b").vector_store().list() == []


class CountingTopicEmbedder(TopicEmbedder):
    def __init__(self) -> None:
        self.embedded_texts: list[str] = []
        self.queries: list[str] = []

    def embed(self, texts: Sequence[str]) -> list[list[float]]:
        self.embedded_texts.extend(texts)
        return super().embed(texts)

    def embed_query(self, query: str) -> list[float]:
        self.queries.append(query)
        return self._embed(query)
