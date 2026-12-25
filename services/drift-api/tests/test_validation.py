"""Equivalence partitioning (ep-*) and boundary values (bva-*) for batches, events and settings."""

import pytest
from pydantic import ValidationError

from app.main import MAX_ROWS, MIN_ROWS, Settings
from conftest import REQUEST, RESPONSE, rows, running, send

ROW = {"orders": 3, "days": 30.0}


@pytest.mark.parametrize(("count", "status"), [
    pytest.param(0, 422, id="ep-empty"),
    pytest.param(MIN_ROWS - 1, 422, id="bva-below-min"),
    pytest.param(MIN_ROWS, 200, id="bva-min"),
    pytest.param(MAX_ROWS, 200, id="bva-max"),
    pytest.param(MAX_ROWS + 1, 422, id="bva-above-max"),
])
async def test_batch_size(app, count, status):
    async with running(app) as client:
        assert (await client.post("/v1/drift", json={"instances": [ROW] * count})).status_code == status


@pytest.mark.parametrize(("value", "status"), [
    pytest.param("0", 200, id="ep-zero"),
    pytest.param("-1.5", 200, id="ep-negative"),
    pytest.param("null", 200, id="ep-null"),
    pytest.param('"3"', 422, id="ep-string"),
    pytest.param("true", 422, id="ep-bool"),
    pytest.param("NaN", 422, id="ep-nan"),
    pytest.param("1e999", 422, id="bva-infinity"),
    pytest.param("[1]", 422, id="ep-list"),
])
async def test_feature_value(app, value, status):
    bad = '{"orders": %s, "days": 30}' % value
    body = '{"instances": [%s]}' % ", ".join([bad] * MIN_ROWS)
    async with running(app) as client:
        reply = await client.post("/v1/drift", content=body, headers={"content-type": "application/json"})
    assert reply.status_code == status


@pytest.mark.parametrize("row", [
    pytest.param({**ROW, "other": 1}, id="ep-extra-feature"),
    pytest.param({**ROW, "prediction": 0.5}, id="ep-prediction-is-not-an-input"),
])
async def test_unknown_feature_is_named(app, row):
    async with running(app) as client:
        reply = await client.post("/v1/drift", json={"instances": [ROW] * (MIN_ROWS - 1) + [row]})
    assert reply.status_code == 422 and (set(row) - set(ROW)).pop() in reply.text


@pytest.mark.parametrize(("kind", "body", "status"), [
    pytest.param(REQUEST, {"instances": [ROW]}, 204, id="ep-request"),
    pytest.param(RESPONSE, {"predictions": [0.0, 1.0], "model_version": "13"}, 204, id="bva-prediction-0-and-1"),
    pytest.param(REQUEST, {"instances": []}, 422, id="ep-empty-request"),
    pytest.param(REQUEST, {"predictions": [0.5]}, 422, id="ep-body-of-the-other-type"),
    pytest.param(RESPONSE, {"predictions": [1.01], "model_version": "13"}, 422, id="bva-prediction-above-1"),
    pytest.param(RESPONSE, {"predictions": [-0.01], "model_version": "13"}, 422, id="bva-prediction-below-0"),
    pytest.param(RESPONSE, {"predictions": [0.5]}, 422, id="ep-no-model-version"),
    pytest.param(REQUEST, {"instances": [{"unknown": 1}]}, 422, id="ep-unknown-feature"),
    pytest.param("com.example.other", {"instances": [ROW]}, 422, id="ep-other-event-type"),
])
async def test_event(app, kind, body, status):
    async with running(app) as client:
        assert (await send(client, kind, body)).status_code == status
        kept = (await client.get("/v1/drift")).json()["rows"]
    assert kept == (1 if (kind, status) == (REQUEST, 204) else 0)  # a rejected event leaves no trace in the window


async def test_event_without_type_rejected(app):
    async with running(app) as client:
        assert (await client.post("/events", json={"instances": [ROW]})).status_code == 422


@pytest.mark.parametrize("bad", [
    pytest.param({"window_rows": MIN_ROWS - 1}, id="bva-window-below-min"),
    pytest.param({"window_rows": 100_001}, id="bva-window-above-max"),
    pytest.param({"model_version": ""}, id="ep-empty-version"),
])
def test_settings_rejected(bad, settings):
    with pytest.raises(ValidationError):
        Settings(**{**settings.model_dump(), **bad})


def test_settings_bounds_accepted(settings):
    for size in (MIN_ROWS, 100_000):
        assert Settings(**{**settings.model_dump(), "window_rows": size}).window_rows == size


async def test_large_request_event_keeps_only_the_newest_rows(app):
    async with running(app) as client:
        await send(client, REQUEST, {"instances": rows(1_001)})
        assert (await client.get("/v1/drift")).json()["rows"] == 1_000
