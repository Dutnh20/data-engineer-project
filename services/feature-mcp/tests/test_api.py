"""REST + MCP behaviour: answers, typed errors, last-known-good fallback, cache bounds, start-up (R16–R18, R28)."""

import asyncio
import time
from unittest.mock import patch

import pytest

from app.main import Settings, build
from conftest import CHUNK_ID, CHUNKS, MAX_KNOWN, USERS, mcp_session, running, sample


async def test_user_features(app, store):
    async with running(app) as client:
        r = await client.get("/v1/users/7/features")
    assert r.status_code == 200
    assert r.json() == {"customer_id": 7, **USERS[7], "stale": False}
    # Reads go through the feature service resolved once at start-up.
    store.get_feature_service.assert_called_once_with("agent_customer_context")
    assert store.get_online_features_async.call_args.kwargs == {
        "features": store.get_feature_service.return_value, "entity_rows": [{"customer_id": 7}]}


async def test_customer_without_recent_clickstream_is_found(app):
    async with running(app) as client:
        body = (await client.get(f"/v1/users/{MAX_KNOWN}/features")).json()
    assert body["f_customer_total_orders_90d"] == 1 and body["views_1h"] is None


async def test_unknown_customer_and_chunk_are_404(app):
    async with running(app) as client:
        for path in ("/v1/users/8/features", "/v1/chunks/ffffffffffffffff"):
            r = await client.get(path)
            assert r.status_code == 404 and r.json()["error"] == "not_found"
    assert r.json()["detail"] == "chunk ffffffffffffffff does not exist"


async def test_chunk(app):
    async with running(app) as client:
        r = await client.get(f"/v1/chunks/{CHUNK_ID}")
    assert r.json() == {"chunk_id": CHUNK_ID, **CHUNKS[CHUNK_ID], "stale": False}


@pytest.mark.parametrize("outage", [TimeoutError(), ConnectionError("db down")], ids=["timeout", "error"])
async def test_outage_serves_last_known_good(app, store, outage, caplog):
    labels = {"tool": "feature_get_user_features", "error_type": "fallback_used"}
    before = sample("edai_mcp_tool_errors_total", **labels)
    async with running(app) as client:
        await client.get("/v1/users/7/features")  # warms the cache
        store.get_online_features_async.side_effect = outage
        r = await client.get("/v1/users/7/features")

    assert r.status_code == 200 and r.json() == {"customer_id": 7, **USERS[7], "stale": True}
    assert sample("edai_mcp_tool_errors_total", **labels) == before + 1
    assert read_failures(caplog) == [("feature_get_user_features", type(outage).__name__, True)]


def read_failures(caplog):
    return [(r.tool, r.error, r.fallback) for r in caplog.records if r.getMessage() == "online store read failed"]


async def test_chunk_outage_serves_last_known_good(app, store):
    labels = {"tool": "feature_get_chunk", "error_type": "fallback_used"}
    before = sample("edai_mcp_tool_errors_total", **labels)
    async with running(app) as client:
        await client.get(f"/v1/chunks/{CHUNK_ID}")
        store.get_online_features_async.side_effect = ConnectionError("db down")
        r = await client.get(f"/v1/chunks/{CHUNK_ID}")
    assert r.json()["stale"] is True
    assert sample("edai_mcp_tool_errors_total", **labels) == before + 1


@pytest.mark.parametrize(("outage", "status", "error"), [
    (TimeoutError(), 503, "upstream_timeout"),
    (ConnectionError("db down"), 502, "upstream_5xx"),
])
async def test_outage_without_cached_value_is_typed(app, store, outage, status, error, caplog):
    store.get_online_features_async.side_effect = outage
    async with running(app) as client:
        r = await client.get("/v1/users/7/features")
    assert r.status_code == status
    assert r.json() == {"error": error, "detail": "feature store unavailable, retry later"}  # no "db down"
    assert read_failures(caplog) == [("feature_get_user_features", type(outage).__name__, False)]


async def test_cold_deadline_only_after_idle_and_preserves_fast_fallback(store):
    settings = Settings(online_timeout_s=0.5, cold_read_timeout_s=2)
    async with running(build(settings, store)) as client:
        with (patch("app.main.wait_or_abandon", side_effect=asyncio.wait_for) as wait,
              patch("app.main.time") as clock):
            clock.monotonic.side_effect = [0, 1, 2, 33, 65]
            for customer in (7, 7, MAX_KNOWN, 7, 8):
                expected = 404 if customer == 8 else 200
                assert (await client.get(f"/v1/users/{customer}/features")).status_code == expected
            assert [call.args[1] for call in wait.call_args_list] == [2, 0.5, 0.5, 0.5, 2]


async def test_hung_store_answers_within_the_timeout(app, store):
    cancelled = asyncio.Event()

    async def hung(**kwargs):
        try:
            await asyncio.sleep(10)
        except asyncio.CancelledError:
            await asyncio.sleep(0.5)  # psycopg waits for a hung server to acknowledge the cancel
            cancelled.set()
            raise

    async with running(app) as client:
        await client.get("/v1/users/7/features")
        store.get_online_features_async.side_effect = hung
        started = time.perf_counter()
        body = (await client.get("/v1/users/7/features")).json()
        elapsed = time.perf_counter() - started
        await asyncio.wait_for(cancelled.wait(), 2)  # the read is still cancelled, in the background
    assert body["stale"] is True and elapsed < 0.4


async def test_fallback_can_be_disabled(store):
    async with running(build(Settings(online_timeout_s=0.05, fallback_enabled=False), store)) as client:
        await client.get("/v1/users/7/features")
        store.get_online_features_async.side_effect = TimeoutError()
        assert (await client.get("/v1/users/7/features")).status_code == 503


@pytest.mark.parametrize(("cache_size", "cached"), [(0, []), (1, [MAX_KNOWN]), (2, [7, MAX_KNOWN])])
async def test_cache_is_bounded_lru(store, cache_size, cached):
    async with running(build(Settings(online_timeout_s=0.05, cache_size=cache_size), store)) as client:
        for customer in (7, MAX_KNOWN, 8):  # 8 is unknown and never cached
            await client.get(f"/v1/users/{customer}/features")
        store.get_online_features_async.side_effect = TimeoutError()
        served = [c for c in (7, MAX_KNOWN, 8) if (await client.get(f"/v1/users/{c}/features")).status_code == 200]
    assert served == cached


async def test_mcp_tools(app):
    labels = {"server": "feature-mcp", "tool": "feature_get_user_features", "caller": "agent-data", "status": "ok"}
    before = sample("edai_mcp_tool_calls_total", **labels)

    async with mcp_session(app) as session:
        tools = {t.name: t for t in (await session.list_tools()).tools}
        user = await session.call_tool("feature_get_user_features", {"customer_id": 7})
        chunk = await session.call_tool("feature_get_chunk", {"chunk_id": CHUNK_ID})
        missing = await session.call_tool("feature_get_user_features", {"customer_id": 8})

    assert sorted(tools) == ["feature_get_chunk", "feature_get_user_features"]
    assert tools["feature_get_user_features"].input_schema["properties"]["customer_id"]["minimum"] == 1
    assert user.structured_content == {"customer_id": 7, **USERS[7], "stale": False}
    assert chunk.structured_content["doc_id"] == "policy-returns"
    assert missing.is_error and "customer 8" in missing.content[0].text
    assert sample("edai_mcp_tool_calls_total", **labels) == before + 1


async def test_start_up_warms_the_online_store(app, store):
    async with running(app):
        assert [c.kwargs for c in store.get_online_features_async.call_args_list] == [
            {"features": store.get_feature_service.return_value, "entity_rows": [{"customer_id": 1}]}]


async def test_start_up_survives_a_failing_warm_up(app, store):
    store.get_online_features_async.side_effect = ConnectionError("db down")
    async with running(app) as client:
        assert (await client.get("/healthz")).status_code == 200


async def test_lifecycle_opens_and_closes_the_store(app, store):
    async with running(app):
        store.initialize.assert_awaited_once()
        store.close.assert_not_awaited()
    store.close.assert_awaited_once()


async def test_missing_feature_service_fails_start_up(app, store):
    store.get_feature_service.side_effect = LookupError("agent_customer_context")
    with pytest.RaisesGroup(LookupError):  # wrapped by the MCP session manager's task group
        async with running(app):
            pass


async def test_default_store_opens_the_configured_repo(store):
    with patch("app.main.FeatureStore", return_value=store) as feature_store:
        async with running(build(Settings(feast_repo_path="/opt/repo"))) as client:
            assert (await client.get("/v1/users/7/features")).status_code == 200
    feature_store.assert_called_once_with(repo_path="/opt/repo")


async def test_probes_do_not_depend_on_the_store(app, store):
    store.get_online_features_async.side_effect = ConnectionError()
    async with running(app) as client:
        assert (await client.get("/healthz")).status_code == 200
        assert (await client.get("/readyz")).status_code == 200


def test_settings_from_env(monkeypatch):
    monkeypatch.setenv("EDAI_ONLINE_TIMEOUT_S", "0.2")
    monkeypatch.setenv("EDAI_FALLBACK_ENABLED", "false")
    s = Settings()
    assert (s.online_timeout_s, s.fallback_enabled, s.feast_repo_path) == (0.2, False, "/repo")
