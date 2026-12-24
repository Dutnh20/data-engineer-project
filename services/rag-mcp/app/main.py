"""rag-mcp: MCP tool `rag_search_chunks`, vector search over RAG chunks in the Feast online store (docs/plan/07, T37).

Queries are embedded with the indexing pipeline's own model, commit, prefix and normalisation (pipelines.rag.embedding),
so query and chunk vectors live in the same space. Run: uvicorn --factory app.main:build
"""

import asyncio
import logging
from contextlib import asynccontextmanager
from typing import Annotated, Any

from fastapi import FastAPI
from feast import FeatureStore
from pydantic import BaseModel, Field, StringConstraints

from edai_service import EdaiMCPServer, ServiceSettings, ToolFailure, create_app
from pipelines.rag import embedding

log = logging.getLogger("rag_mcp")
# No embedding column: Feast still ranks by the vector index, and 384 floats per hit would only bloat the answer.
FEATURES = ["document_chunks:doc_id", "document_chunks:doc_type", "document_chunks:chunk_text"]
Query = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=1000),
                  Field(description="Question or keywords, Vietnamese or English")]
TopK = Annotated[int, Field(ge=1, le=20, description="Number of chunks to return")]


class Settings(ServiceSettings):
    """Settings read from environment variables."""
    feast_repo_path: str = "/repo"
    search_timeout_s: float = Field(default=2.0, gt=0, le=30)


class ChunkHit(BaseModel):
    """One retrieved chunk and its similarity."""
    chunk_id: str
    doc_id: str = Field(description="Source document, e.g. shipping-ha-noi, returns-electronics, faq-coupon")
    doc_type: str = Field(description="shipping_policy, returns_policy, faq or product")
    chunk_text: str = Field(description="Chunk text; its first line is 'document title - section'")
    score: float = Field(description="Cosine similarity to the query (1 = same direction)")


class SearchResult(BaseModel):
    """Chunks most similar to the query, best first."""

    chunks: list[ChunkHit]
    embedding_model: str = Field(description="Model and commit used for the query and the index")


def to_hits(raw: dict[str, list[Any]]) -> list[ChunkHit]:
    """Feast result columns -> hits sorted by score. Feast does not return rows in distance order."""
    hits = [ChunkHit(chunk_id=c, doc_id=d, doc_type=t, chunk_text=x, score=round(1 - dist, 6))
            for c, d, t, x, dist in zip(raw["chunk_id"], raw["doc_id"], raw["doc_type"], raw["chunk_text"],
                                        raw["distance"])]
    return sorted(hits, key=lambda h: (-h.score, h.chunk_id))


def build(settings: Settings | None = None, store: Any = None, encoder: Any = None) -> FastAPI:
    """App factory; tests pass a fake store and encoder, production loads the Feast repo and the baked-in model."""
    settings = settings or Settings()
    state: dict[str, Any] = {}
    mcp = EdaiMCPServer("rag-mcp")

    def search(query: str, top_k: int) -> list[ChunkHit]:
        vector = embedding.encode(state["encoder"], embedding.QUERY, [query])[0]
        return to_hits(state["store"].retrieve_online_documents_v2(
            features=FEATURES, query=vector.tolist(), top_k=top_k, distance_metric="cosine").to_dict())

    @mcp.tool()
    async def rag_search_chunks(query: Query, top_k: TopK = 5) -> SearchResult:
        """Search the store's own documents (shipping, returns and warranty policies, FAQ, product pages) and return
        the most relevant text chunks with their source doc_id. Use it to ground answers about store rules or products."""
        try:
            # A thread: Feast's vector search and the CPU model are blocking. On timeout the thread finishes alone.
            chunks = await asyncio.wait_for(asyncio.to_thread(search, query, top_k), settings.search_timeout_s)
        except TimeoutError as exc:
            raise ToolFailure("upstream_timeout", "document search timed out, retry later") from exc
        except Exception as exc:
            log.warning("document search failed", exc_info=True)
            raise ToolFailure("upstream_5xx", "document search failed, retry later") from exc
        return SearchResult(chunks=chunks, embedding_model=embedding.MODEL_ID)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        state["store"] = store or await asyncio.to_thread(FeatureStore, repo_path=settings.feast_repo_path)
        # A missing feature view fails start-up (helm --atomic rolls back); the pod turns Ready only once the model
        # is loaded and warmed up, so the first real query is not the slow one.
        await asyncio.to_thread(state["store"].get_feature_view, "document_chunks")
        state["encoder"] = encoder or await asyncio.to_thread(embedding.load)
        await asyncio.to_thread(embedding.encode, state["encoder"], embedding.QUERY, ["khởi động"])
        yield

    return create_app(settings, mcp_server=mcp, lifespan=lifespan)
