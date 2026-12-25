"""REST Web API of ml-mcp: customer id -> online features -> model (sheet final, F02). Same core as the MCP tool."""

import httpx
import pytest

from conftest import NAMES, running, sample

INT64_MAX = 2**63 - 1


def url(customer_id):
    return f"/v1/customers/{customer_id}/purchase-propensity"


async def test_rest_returns_what_the_tool_returns(app, kserve):
    count, total = ("edai_purchase_probability_count", "edai_purchase_probability_sum")
    before = sample(count, model_version="3"), sample(total, model_version="3")
    async with running(app) as client:
        reply = await client.get(url(7))
    assert reply.status_code == 200
    assert reply.json() == {"customer_id": 7, "probability": 0.42, "model_version": "3",
                            "features_as_of": "2026-12-06T00:00:00Z"}
    assert sample(count, model_version="3") == before[0] + 1
    assert sample(total, model_version="3") == pytest.approx(before[1] + 0.42)
    assert sample("edai_purchase_model_seconds_count", model_version="3") >= 1


@pytest.mark.parametrize(("customer_id", "status"), [
    pytest.param("7", 200, id="ep-known"),
    pytest.param("8", 404, id="ep-unknown"),
    pytest.param("0", 422, id="bva-below-min"),
    pytest.param("1", 404, id="bva-min"),
    pytest.param(str(INT64_MAX), 404, id="bva-int64-max"),
    pytest.param(str(INT64_MAX + 1), 422, id="bva-above-int64"),
    pytest.param("abc", 422, id="ep-non-numeric"),
    pytest.param("7.5", 422, id="ep-fraction"),
])
async def test_customer_id(app, customer_id, status):
    async with running(app) as client:
        assert (await client.get(url(customer_id))).status_code == status


async def test_failures_have_their_own_status(app, store, kserve):
    async with running(app) as client:
        kserve["predict"].mock(return_value=httpx.Response(503))
        reply = await client.get(url(7))
        assert (reply.status_code, reply.json()["error"]) == (503, "model_unavailable")

        store.get_online_features_async.side_effect = TimeoutError
        reply = await client.get(url(7))
        assert (reply.status_code, reply.json()["error"]) == (503, "upstream_timeout")

        store.get_online_features_async.side_effect = ConnectionError("password=secret")
        reply = await client.get(url(7))
        assert (reply.status_code, reply.json()["error"]) == (502, "upstream_5xx")
        assert "secret" not in reply.text


def explained(contributions, **changes):
    """KServe :explain reply for one customer."""
    return httpx.Response(200, json={"predictions": [0.42], "model_version": "3",
                                     "explanations": [{"base": -1.0, "contributions": contributions}]} | changes)


async def test_explanation_lists_the_strongest_reason_first(app, kserve):
    effects = dict(zip(NAMES, [0.1, 0.5, 0.0, -0.9, 0.2]))
    kserve["explain"].mock(return_value=explained(effects))
    async with running(app) as client:
        reply = await client.get(url(7) + "/explanation")
    assert reply.status_code == 200
    body = reply.json()
    assert {k: body[k] for k in ("customer_id", "probability", "model_version", "features_as_of")} == {
        "customer_id": 7, "probability": 0.42, "model_version": "3", "features_as_of": "2026-12-06T00:00:00Z"}
    assert body["base_probability"] == pytest.approx(0.2689414)  # sigmoid(-1)
    assert body["reasons"] == [
        {"feature": NAMES[3], "value": 375_000.0, "effect": -0.9},
        {"feature": NAMES[1], "value": 10, "effect": 0.5},
        {"feature": NAMES[4], "value": 3, "effect": 0.2},
        {"feature": NAMES[0], "value": 12, "effect": 0.1},
        {"feature": NAMES[2], "value": 4_500_000, "effect": 0.0}]


@pytest.mark.parametrize("reply", [
    pytest.param(httpx.Response(200, json={"predictions": [0.42], "model_version": "3"}), id="ep-old-model-image"),
    pytest.param(explained(dict.fromkeys(NAMES[:4], 0.1)), id="ep-feature-missing"),
    pytest.param(explained(dict.fromkeys(NAMES, "0.1")), id="ep-effect-is-text"),
    pytest.param(httpx.Response(500), id="ep-server-error"),
])
async def test_explanation_is_never_made_up(app, kserve, reply):
    kserve["explain"].mock(return_value=reply)
    async with running(app) as client:
        answer = await client.get(url(7) + "/explanation")
    assert (answer.status_code, answer.json()["error"]) == (503, "model_unavailable")


async def test_explanation_of_an_unknown_customer(app):
    async with running(app) as client:
        assert (await client.get(url(8) + "/explanation")).status_code == 404
