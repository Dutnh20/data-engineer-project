"""EP (ep-*) / BVA (bva-*) for rag_search_chunks inputs (R29, table in docs/plan/09) and property tests (R31)."""

import pytest
from hypothesis import given, settings as hsettings, strategies as st
from pydantic import ValidationError

from app.main import Settings, to_hits
from conftest import mcp_session


@pytest.mark.parametrize(("args", "ok"), [
    pytest.param({"query": "phí giao hàng"}, True, id="ep-normal-query-default-top-k"),
    pytest.param({"query": ""}, False, id="bva-query-0-chars"),
    pytest.param({"query": "   "}, False, id="ep-query-only-whitespace"),
    pytest.param({"query": "a"}, True, id="bva-query-1-char"),
    pytest.param({"query": "a" * 1000}, True, id="bva-query-1000-chars"),
    pytest.param({"query": "a" * 1001}, False, id="bva-query-1001-chars"),
    pytest.param({}, False, id="ep-query-missing"),
    pytest.param({"query": 42}, False, id="ep-query-not-text"),
    pytest.param({"query": "x", "top_k": 0}, False, id="bva-top-k-0"),
    pytest.param({"query": "x", "top_k": 1}, True, id="bva-top-k-1"),
    pytest.param({"query": "x", "top_k": 20}, True, id="bva-top-k-20"),
    pytest.param({"query": "x", "top_k": 21}, False, id="bva-top-k-21"),
    pytest.param({"query": "x", "top_k": "abc"}, False, id="ep-top-k-not-number"),
])
async def test_inputs(app, store, args, ok):
    async with mcp_session(app) as session:
        result = await session.call_tool("rag_search_chunks", args)
    assert result.is_error is not ok
    assert store.retrieve_online_documents_v2.called is ok  # invalid input never reaches the store


@pytest.mark.parametrize("bad", [pytest.param(0, id="bva-timeout-0"), pytest.param(30.01, id="bva-timeout-above-30")])
def test_settings_bounds(bad):
    with pytest.raises(ValidationError):
        Settings(search_timeout_s=bad)


distances = st.lists(st.floats(0, 2, allow_nan=False), max_size=20)


@hsettings(max_examples=300, deadline=None)
@given(distances)
def test_hits_are_best_first_and_keep_every_row(dist):
    raw = {"chunk_id": [f"c{i}" for i in range(len(dist))], "doc_id": ["d"] * len(dist),
           "doc_type": ["faq"] * len(dist), "chunk_text": ["t"] * len(dist), "distance": dist}
    hits = to_hits(raw)
    assert sorted(h.chunk_id for h in hits) == sorted(raw["chunk_id"])
    assert all(a.score >= b.score for a, b in zip(hits, hits[1:]))
    assert all(-1 <= h.score <= 1 for h in hits)  # cosine distance is in [0, 2]


@hsettings(max_examples=200, deadline=None)
@given(distances)
def test_ranking_is_idempotent_and_order_independent(dist):
    raw = {"chunk_id": [f"c{i}" for i in range(len(dist))], "doc_id": ["d"] * len(dist),
           "doc_type": ["faq"] * len(dist), "chunk_text": ["t"] * len(dist), "distance": dist}
    reversed_raw = {k: v[::-1] for k, v in raw.items()}
    assert to_hits(raw) == to_hits(raw) == to_hits(reversed_raw)  # ties broken by chunk_id, not by Feast's order
