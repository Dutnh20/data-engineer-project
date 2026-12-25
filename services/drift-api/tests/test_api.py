"""drift-api over HTTP: batches, live inference events, metrics and probes."""

import pytest

from app.main import build
from conftest import NAMES, REQUEST, RESPONSE, rows, running, sample, send
from ml import drift


async def test_batch_like_the_reference_is_not_drifted(app):
    async with running(app) as client:
        reply = await client.post("/v1/drift", json={"instances": rows(1_000)})
    body = reply.json()
    assert reply.status_code == 200 and body["rows"] == 1_000 and body["drifted"] is False
    assert list(body["psi"]) == NAMES  # a batch of inputs holds no predictions
    assert max(body["psi"].values()) < 0.1
    assert body["threshold"] == drift.THRESHOLD and body["model_version"] == "13"


async def test_batch_with_one_changed_feature_is_drifted(app):
    async with running(app) as client:
        body = (await client.post("/v1/drift", json={"instances": rows(1_000, days=45)})).json()
    assert body["drifted"] is True
    assert body["psi"]["days"] > drift.THRESHOLD > body["psi"]["orders"]


async def test_batch_does_not_change_the_live_window(app):
    async with running(app) as client:
        await client.post("/v1/drift", json={"instances": rows(1_000, days=45)})
        assert (await client.get("/v1/drift")).json()["rows"] == 0


async def test_live_window_waits_for_enough_rows(app):
    async with running(app) as client:
        await send(client, REQUEST, {"instances": rows(199)})
        early = (await client.get("/v1/drift")).json()
        assert early == {"rows": 199, "drifted": False, "threshold": drift.THRESHOLD, "psi": {}, "model_version": "13"}
        await send(client, REQUEST, {"instances": rows(1)})
        assert list((await client.get("/v1/drift")).json()["psi"]) == NAMES


async def test_live_window_forgets_old_requests(app):
    """1,000 drifted rows push out the 1,000 normal ones, and the other way round after recovery."""
    async with running(app) as client:
        for days, drifted in ((30, False), (45, True), (30, False)):
            for part in range(10):
                assert (await send(client, REQUEST, {"instances": rows(100, days=days, seed=part)})).status_code == 204
            body = (await client.get("/v1/drift")).json()
            assert (body["rows"], body["drifted"]) == (1_000, drifted)


async def test_prediction_drift_comes_from_response_events(app):
    async with running(app) as client:
        await send(client, REQUEST, {"instances": rows(300)})
        await send(client, RESPONSE, {"predictions": [0.9] * 300, "model_version": "13"})
        body = (await client.get("/v1/drift")).json()
    assert list(body["psi"]) == [*NAMES, "prediction"]
    assert body["drifted"] is True and body["psi"]["prediction"] > drift.THRESHOLD


async def test_predictions_of_another_model_version_are_not_compared(app):
    """The reference belongs to one version; the other arm of an A/B test must not look like drift."""
    before = sample("edai_drift_events_total", type="other_version") or 0
    async with running(app) as client:
        await send(client, REQUEST, {"instances": rows(300)})
        assert (await send(client, RESPONSE, {"predictions": [0.9] * 300, "model_version": "14"})).status_code == 204
        assert "prediction" not in (await client.get("/v1/drift")).json()["psi"]
    assert sample("edai_drift_events_total", type="other_version") == before + 1


async def test_missing_features_count_as_missing_values(app):
    async with running(app) as client:
        body = (await client.post("/v1/drift", json={"instances": [{**r, "days": None} for r in rows(500)]})).json()
        absent = (await client.post("/v1/drift", json={"instances": [{"orders": r["orders"]} for r in rows(500)]})).json()
    assert body["psi"]["days"] > drift.THRESHOLD and absent["psi"] == body["psi"]


async def test_metrics_are_computed_from_the_live_window(app):
    async with running(app) as client:
        assert "edai_drift_psi" in (await client.get("/metrics")).text
        assert sample("edai_drift_psi", feature="days") != sample("edai_drift_psi", feature="days")  # NaN: no data yet
        await send(client, REQUEST, {"instances": rows(500, days=45)})
        live = (await client.get("/v1/drift")).json()
        assert sample("edai_drift_psi", feature="days") == pytest.approx(live["psi"]["days"])
        assert sample("edai_drift_window_rows") == 500
        assert sample("edai_drift_threshold") == drift.THRESHOLD


async def test_probes(app):
    async with running(app) as client:
        assert (await client.get("/healthz")).status_code == 200
        assert (await client.get("/readyz")).status_code == 200


def test_missing_profile_stops_the_start(settings, tmp_path):
    """The pod never becomes Ready, so helm --atomic returns to the previous release."""
    with pytest.raises(FileNotFoundError):
        build(settings.model_copy(update={"profile_path": str(tmp_path / "none.json")}))
