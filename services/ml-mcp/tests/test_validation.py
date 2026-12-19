"""Equivalence partitioning (ep-*) and boundary values (bva-*) for the tool input, the KServe reply and the settings
(R29, docs/plan/09)."""

import httpx
import pytest
from pydantic import ValidationError

from app.main import Settings
from conftest import mcp_session

INT64_MAX = 2**63 - 1


@pytest.mark.parametrize(("args", "valid"), [
    pytest.param({"customer_id": 7}, True, id="ep-valid"),
    pytest.param({"customer_id": 0}, False, id="bva-below-min"),
    pytest.param({"customer_id": 1}, True, id="bva-min"),
    pytest.param({"customer_id": INT64_MAX}, True, id="bva-int64-max"),
    pytest.param({"customer_id": INT64_MAX + 1}, False, id="bva-above-int64"),
    pytest.param({"customer_id": -5}, False, id="ep-negative"),
    pytest.param({"customer_id": "abc"}, False, id="ep-non-numeric"),
    pytest.param({"customer_id": 7.5}, False, id="ep-fraction"),
    pytest.param({}, False, id="ep-missing"),
])
async def test_customer_id(app, store, args, valid):
    async with mcp_session(app) as session:
        store.get_online_features_async.reset_mock()  # forget the start-up warm-up read
        result = await session.call_tool("ml_predict_purchase", args)
    assert store.get_online_features_async.called == valid  # invalid input never reaches the feature store
    assert result.is_error != (args == {"customer_id": 7})  # 1 and INT64_MAX are valid but unknown -> not_found


@pytest.mark.parametrize(("body", "probability"), [
    pytest.param('{"predictions": [0.0], "model_version": "1"}', 0.0, id="bva-min"),
    pytest.param('{"predictions": [1.0], "model_version": "1"}', 1.0, id="bva-max"),
    pytest.param('{"predictions": [1], "model_version": "1"}', 1.0, id="ep-integer"),
    pytest.param('{"predictions": [0.3], "model_version": "1", "extra": 1}', 0.3, id="ep-extra-field"),
    pytest.param('{"predictions": [-1e-9], "model_version": "1"}', None, id="bva-below-min"),
    pytest.param('{"predictions": [1.000001], "model_version": "1"}', None, id="bva-above-max"),
    pytest.param('{"predictions": [NaN], "model_version": "1"}', None, id="ep-nan"),
    pytest.param('{"predictions": [true], "model_version": "1"}', None, id="ep-bool"),
    pytest.param('{"predictions": ["0.5"], "model_version": "1"}', None, id="ep-string"),
    pytest.param('{"predictions": [null], "model_version": "1"}', None, id="ep-null"),
    pytest.param('{"predictions": [], "model_version": "1"}', None, id="bva-zero-predictions"),
    pytest.param('{"predictions": [0.1, 0.2], "model_version": "1"}', None, id="bva-two-predictions"),
    pytest.param('{"predictions": [0.5], "model_version": ""}', None, id="bva-empty-version"),
    pytest.param('{"predictions": [0.5], "model_version": 3}', None, id="ep-version-not-string"),
    pytest.param('{"predictions": [0.5]}', None, id="ep-version-missing"),
    pytest.param("<html>502 Bad Gateway</html>", None, id="ep-not-json"),
])
async def test_model_reply(app, kserve, body, probability):
    kserve["predict"].mock(return_value=httpx.Response(200, content=body))
    async with mcp_session(app) as session:
        result = await session.call_tool("ml_predict_purchase", {"customer_id": 7})
    if probability is None:
        assert result.is_error and "no prediction made" in result.content[0].text
    else:
        assert not result.is_error and result.structured_content["probability"] == probability


@pytest.mark.parametrize(("field", "value", "valid"), [
    pytest.param("online_timeout_s", 0, False, id="bva-online-timeout-zero"),
    pytest.param("online_timeout_s", 10, True, id="bva-online-timeout-max"),
    pytest.param("online_timeout_s", 10.01, False, id="bva-online-timeout-above-max"),
    pytest.param("kserve_timeout_s", 0, False, id="bva-kserve-timeout-zero"),
    pytest.param("kserve_timeout_s", 30, True, id="bva-kserve-timeout-max"),
    pytest.param("kserve_timeout_s", 30.01, False, id="bva-kserve-timeout-above-max"),
    pytest.param("model_name", "m", True, id="bva-model-name-1-char"),
    pytest.param("model_name", "", False, id="bva-model-name-empty"),
    pytest.param("model_name", "a" * 63, True, id="bva-model-name-63-chars"),
    pytest.param("model_name", "a" * 64, False, id="bva-model-name-64-chars"),
    pytest.param("model_name", "Purchase_Model", False, id="ep-model-name-not-dns"),
    pytest.param("model_name", "../admin", False, id="ep-model-name-path"),
])
def test_settings_bounds(field, value, valid):
    if valid:
        assert getattr(Settings(**{field: value}), field) == value
    else:
        with pytest.raises(ValidationError):
            Settings(**{field: value})
