from __future__ import annotations

from collections.abc import Sequence

from marionette import EmbeddingWorkflowSearch, MemoryWorkflowStore, WorkflowLibrary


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
