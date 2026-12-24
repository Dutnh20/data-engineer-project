"""Equivalence partitioning (ep-*) and boundary values (bva-*) for the Web API and MCP inputs (R29, docs/plan/09)."""

import pytest
from pydantic import ValidationError

from app.main import Settings
from conftest import CHUNK_ID, MAX_KNOWN, mcp_session, running

INT64_MAX = 2**63 - 1


@pytest.mark.parametrize(("customer_id", "status"), [
    pytest.param("7", 200, id="ep-valid-known"),
    pytest.param("8", 404, id="ep-valid-unknown"),
    pytest.param("-5", 422, id="ep-negative"),
    pytest.param("abc", 422, id="ep-non-numeric"),
    pytest.param("7.5", 422, id="ep-fraction"),
    pytest.param("0", 422, id="bva-below-min"),
    pytest.param("1", 404, id="bva-min"),
    pytest.param(str(MAX_KNOWN), 200, id="bva-max-known"),
    pytest.param(str(MAX_KNOWN + 1), 404, id="bva-max-known-plus-1"),
    pytest.param(str(INT64_MAX), 404, id="bva-int64-max"),
    pytest.param(str(INT64_MAX + 1), 422, id="bva-above-int64"),
])
async def test_customer_id(app, customer_id, status):
    async with running(app) as client:
        assert (await client.get(f"/v1/users/{customer_id}/features")).status_code == status


@pytest.mark.parametrize(("chunk_id", "status"), [
    pytest.param(CHUNK_ID, 200, id="ep-valid-known"),
    pytest.param("ffffffffffffffff", 404, id="ep-valid-unknown"),
    pytest.param("0123456789ABCDEF", 422, id="ep-uppercase"),
    pytest.param("0123456789abcdeg", 422, id="ep-non-hex"),
    pytest.param(CHUNK_ID[:15], 422, id="bva-15-chars"),
    pytest.param(CHUNK_ID + "0", 422, id="bva-17-chars"),
])
async def test_chunk_id(app, chunk_id, status):
    async with running(app) as client:
        assert (await client.get(f"/v1/chunks/{chunk_id}")).status_code == status


@pytest.mark.parametrize(("tool", "args"), [
    pytest.param("feature_get_user_features", {"customer_id": 0}, id="bva-customer-below-min"),
    pytest.param("feature_get_user_features", {"customer_id": INT64_MAX + 1}, id="bva-customer-above-int64"),
    pytest.param("feature_get_user_features", {}, id="ep-customer-missing"),
    pytest.param("feature_get_chunk", {"chunk_id": CHUNK_ID[:15]}, id="bva-chunk-15-chars"),
])
async def test_mcp_rejects_invalid_arguments(app, store, tool, args):
    async with mcp_session(app) as session:
        store.get_online_features_async.reset_mock()  # forget the start-up warm-up read
        result = await session.call_tool(tool, args)
    assert result.is_error
    store.get_online_features_async.assert_not_called()


@pytest.mark.parametrize("bad", [
    pytest.param({"online_timeout_s": 0}, id="bva-timeout-zero"),
    pytest.param({"online_timeout_s": 10.01}, id="bva-timeout-above-max"),
    pytest.param({"cache_size": -1}, id="bva-cache-negative"),
])
def test_settings_bounds(bad):
    with pytest.raises(ValidationError):
        Settings(**bad)
