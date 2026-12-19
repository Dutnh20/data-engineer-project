"""ml_predict_purchase over MCP: features -> model contract, typed failures, start-up, probes (R16–R18, R22, R28)."""

import asyncio
import json
from unittest.mock import patch

import httpx
import pytest

from app.main import MODEL_SERVICE, Settings, build
from conftest import KSERVE, NAMES, mcp_session, running, sample

TOOL = "ml_predict_purchase"


def sent(kserve):
    return json.loads(kserve["predict"].calls.last.request.content)


async def test_prediction_from_online_features(app, store, kserve):
    labels = {"server": "ml-mcp", "tool": TOOL, "caller": "agent-ml", "status": "ok"}
    before = sample("edai_mcp_tool_calls_total", **labels)

    async with mcp_session(app) as session:
        result = await session.call_tool(TOOL, {"customer_id": 7})

    assert not result.is_error
    assert result.structured_content == {"customer_id": 7, "probability": 0.42, "model_version": "3",
                                         "features_as_of": "2026-12-06T00:00:00Z"}
    body = sent(kserve)
    assert body == {"instances": [dict(zip(NAMES, [12, 10, 4_500_000, 375_000.0, 3]))]}
    assert list(body["instances"][0]) == NAMES  # the training feature service's order
    store.get_feature_service.assert_called_once_with(MODEL_SERVICE)
    call = store.get_online_features_async.call_args.kwargs
    assert call["features"] is store.get_feature_service.return_value
    assert call["entity_rows"] == [{"customer_id": 7}]
    assert sample("edai_mcp_tool_calls_total", **labels) == before + 1


async def test_start_up_warms_the_online_store(app, store):
    async with running(app):
        assert [c.kwargs for c in store.get_online_features_async.call_args_list] == [
            {"features": store.get_feature_service.return_value, "entity_rows": [{"customer_id": 1}]}]


async def test_start_up_survives_a_failing_warm_up(app, store):
    store.get_online_features_async.side_effect = ConnectionError("db down")
    async with running(app) as client:
        assert (await client.get("/healthz")).status_code == 200


async def test_missing_and_nan_features_are_sent_as_null(app, kserve):
    async with mcp_session(app) as session:
        result = await session.call_tool(TOOL, {"customer_id": 9})

    assert sent(kserve)["instances"][0] == dict(zip(NAMES, [1, 0, None, None, 40]))
    assert result.structured_content["features_as_of"] == "2026-12-05T00:00:00Z"  # oldest feature actually used


async def test_unknown_customer_is_not_found(app, kserve):
    before = sample("edai_mcp_tool_errors_total", tool=TOOL, error_type="not_found")
    async with mcp_session(app) as session:
        result = await session.call_tool(TOOL, {"customer_id": 8})
    assert result.is_error and "no online features" in result.content[0].text
    assert not kserve["predict"].called
    assert sample("edai_mcp_tool_errors_total", tool=TOOL, error_type="not_found") == before + 1


async def slow_model(request):
    await asyncio.sleep(1)
    return httpx.Response(200, json={"predictions": [0.5], "model_version": "3"})


@pytest.mark.parametrize("failure", [
    pytest.param(lambda request: httpx.Response(503, text="no healthy upstream"), id="model-503"),
    pytest.param(lambda request: httpx.Response(500, json={"error": "db password=secret"}), id="model-500"),
    pytest.param(lambda request: httpx.Response(400, json={"error": "column missing"}), id="contract-drift-400"),
    pytest.param(httpx.ConnectError("connection refused"), id="model-down"),
    pytest.param(slow_model, id="model-slow"),
])
async def test_model_failures_are_typed_and_never_guessed(app, kserve, failure):
    kserve["predict"].mock(side_effect=failure)
    before = sample("edai_mcp_tool_errors_total", tool=TOOL, error_type="model_unavailable")

    async with mcp_session(app) as session:
        start = asyncio.get_running_loop().time()
        result = await session.call_tool(TOOL, {"customer_id": 7})
        elapsed = asyncio.get_running_loop().time() - start

    text = result.content[0].text
    assert result.is_error and "no prediction made" in text and "secret" not in text
    assert result.structured_content is None  # no probability of any kind
    assert elapsed < 0.9  # bounded by kserve_timeout_s (0.2 s), not by the slow model
    assert sample("edai_mcp_tool_errors_total", tool=TOOL, error_type="model_unavailable") == before + 1


async def hung_store(features, entity_rows):
    await asyncio.sleep(10)


@pytest.mark.parametrize(("failure", "error_type"), [
    pytest.param(hung_store, "upstream_timeout", id="store-slow"),
    pytest.param(ConnectionError("db password=secret"), "upstream_5xx", id="store-down"),
])
async def test_store_failures_are_typed(app, store, kserve, failure, error_type):
    store.get_online_features_async.side_effect = failure
    before = sample("edai_mcp_tool_errors_total", tool=TOOL, error_type=error_type)
    async with mcp_session(app) as session:
        result = await session.call_tool(TOOL, {"customer_id": 7})
    assert result.is_error and "retry later" in result.content[0].text
    assert "secret" not in result.content[0].text
    assert not kserve["predict"].called
    assert sample("edai_mcp_tool_errors_total", tool=TOOL, error_type=error_type) == before + 1


async def test_tool_schema(app):
    async with mcp_session(app) as session:
        (tool,) = (await session.list_tools()).tools
    prop = tool.input_schema["properties"]["customer_id"]
    assert tool.name == TOOL and tool.input_schema["required"] == ["customer_id"]
    assert (prop["minimum"], prop["maximum"]) == (1, 2**63 - 1)
    assert "never estimate" in tool.description


async def test_stays_ready_while_the_model_is_down(app, kserve):
    kserve["predict"].mock(return_value=httpx.Response(503))
    async with running(app) as client:
        assert (await client.get("/readyz")).status_code == 200  # Ready, so the tool can say model_unavailable
        assert (await client.get("/healthz")).status_code == 200


async def test_missing_feature_service_fails_start_up(app, store):
    store.get_feature_service.side_effect = LookupError(MODEL_SERVICE)
    with pytest.RaisesGroup(LookupError):  # wrapped by the MCP session manager's task group
        async with running(app):
            pass


async def test_defaults_open_the_repo(store, kserve):
    with patch("app.main.FeatureStore", return_value=store) as feature_store:
        async with mcp_session(build(Settings(feast_repo_path="/opt/repo", kserve_url=KSERVE))) as session:
            result = await session.call_tool(TOOL, {"customer_id": 7})
    feature_store.assert_called_once_with(repo_path="/opt/repo")
    store.initialize.assert_awaited_once()
    store.close.assert_awaited_once()
    assert not result.is_error


def test_settings_from_env(monkeypatch):
    monkeypatch.setenv("EDAI_KSERVE_URL", "http://purchase-propensity-predictor.kserve-models")
    monkeypatch.setenv("EDAI_MODEL_NAME", "purchase-propensity-b")
    monkeypatch.setenv("EDAI_KSERVE_TIMEOUT_S", "2.5")
    s = Settings()
    assert (s.kserve_url, s.model_name, s.kserve_timeout_s) == (
        "http://purchase-propensity-predictor.kserve-models", "purchase-propensity-b", 2.5)
