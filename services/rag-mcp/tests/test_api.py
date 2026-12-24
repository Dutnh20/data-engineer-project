"""rag_search_chunks over MCP: ranking, query embedding, typed failures, start-up, probes (R16–R18, R22, R28)."""

import time
from unittest.mock import patch

import pytest

from app.main import FEATURES, Settings, build
from conftest import mcp_session, running, sample
from pipelines.rag import embedding


async def test_search_ranks_by_similarity(app, store, encoder):
    labels = {"server": "rag-mcp", "tool": "rag_search_chunks", "caller": "agent-data", "status": "ok"}
    before = sample("edai_mcp_tool_calls_total", **labels)

    async with mcp_session(app) as session:
        result = await session.call_tool("rag_search_chunks", {"query": "  Phí giao hàng Ha Noi?  ", "top_k": 3})

    body = result.structured_content
    assert not result.is_error
    assert [c["chunk_id"] for c in body["chunks"]] == ["c1", "c2", "c3"]  # Feast order c2, c1, c3 is re-sorted
    assert [c["score"] for c in body["chunks"]] == [0.9, 0.7, 0.55]
    assert body["chunks"][0] == {"chunk_id": "c1", "doc_id": "shipping-ha-noi", "doc_type": "shipping_policy",
                                 "chunk_text": "Phí giao hàng tới Ha Noi", "score": 0.9}
    assert body["embedding_model"] == embedding.MODEL_ID
    assert sample("edai_mcp_tool_calls_total", **labels) == before + 1


async def test_query_is_embedded_like_the_index(app, store, encoder):
    async with mcp_session(app) as session:
        await session.call_tool("rag_search_chunks", {"query": "  Mã DEMO10  "})

    texts, kwargs = encoder.calls[-1]
    assert texts == ["query: Mã DEMO10"]  # e5 query prefix, surrounding whitespace stripped
    assert kwargs["normalize_embeddings"] is True
    call = store.retrieve_online_documents_v2.call_args.kwargs
    assert call["features"] == FEATURES and call["top_k"] == 5 and call["distance_metric"] == "cosine"
    assert len(call["query"]) == 384 and isinstance(call["query"][0], float)


async def test_tool_schema(app):
    async with mcp_session(app) as session:
        (tool,) = (await session.list_tools()).tools
    props = tool.input_schema["properties"]
    assert tool.name == "rag_search_chunks" and tool.input_schema["required"] == ["query"]
    assert (props["query"]["minLength"], props["query"]["maxLength"]) == (1, 1000)
    assert (props["top_k"]["minimum"], props["top_k"]["maximum"], props["top_k"]["default"]) == (1, 20, 5)


async def test_empty_index_returns_no_chunks(app, store):
    store.retrieve_online_documents_v2.side_effect = None
    store.retrieve_online_documents_v2.return_value.to_dict.return_value = {
        k: [] for k in ("chunk_id", "doc_id", "doc_type", "chunk_text", "distance")}
    async with mcp_session(app) as session:
        result = await session.call_tool("rag_search_chunks", {"query": "bất kỳ"})
    assert not result.is_error and result.structured_content["chunks"] == []


@pytest.mark.parametrize(("failure", "error_type"), [
    pytest.param(lambda **kw: time.sleep(1), "upstream_timeout", id="slow-store"),
    pytest.param(ConnectionError("db password=secret"), "upstream_5xx", id="store-down"),
])
async def test_store_failures_are_typed(app, store, failure, error_type):
    store.retrieve_online_documents_v2.side_effect = failure
    before = sample("edai_mcp_tool_errors_total", tool="rag_search_chunks", error_type=error_type)
    async with mcp_session(app) as session:
        result = await session.call_tool("rag_search_chunks", {"query": "phí giao hàng"})
    assert result.is_error and "retry later" in result.content[0].text
    assert "secret" not in result.content[0].text
    assert sample("edai_mcp_tool_errors_total", tool="rag_search_chunks", error_type=error_type) == before + 1


async def test_start_up_warms_the_model(app, encoder):
    async with running(app) as client:
        assert encoder.calls == [(["query: khởi động"], encoder.calls[0][1])]
        assert (await client.get("/readyz")).status_code == 200


async def test_missing_feature_view_fails_start_up(app, store):
    store.get_feature_view.side_effect = LookupError("document_chunks")
    with pytest.RaisesGroup(LookupError):  # wrapped by the MCP session manager's task group
        async with running(app):
            pass


async def test_defaults_open_the_repo_and_the_baked_in_model(store, encoder):
    with (patch("app.main.FeatureStore", return_value=store) as feature_store,
          patch("app.main.embedding.load", return_value=encoder) as load):
        async with mcp_session(build(Settings(feast_repo_path="/opt/repo"))) as session:
            result = await session.call_tool("rag_search_chunks", {"query": "đổi trả"})
    feature_store.assert_called_once_with(repo_path="/opt/repo")
    load.assert_called_once_with()
    assert not result.is_error


def test_settings_from_env(monkeypatch):
    monkeypatch.setenv("EDAI_SEARCH_TIMEOUT_S", "0.5")
    assert Settings().search_timeout_s == 0.5
