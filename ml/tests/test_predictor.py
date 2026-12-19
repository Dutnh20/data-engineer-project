"""ml/serving/predictor.py: V1 input validation (EP/BVA) and a round trip through a model saved the way the pipeline
saves it (MLflow sklearn flavor, skops). Needs kserve, so it runs in the predictor image (ml/serving/Dockerfile)."""

import math

import numpy as np
import pandas as pd
import pytest

pytest.importorskip("kserve")
import mlflow.sklearn  # noqa: E402
from kserve.errors import InvalidInput  # noqa: E402

from ml import training  # noqa: E402
from ml.serving import predictor  # noqa: E402

NAMES = ["orders_90d", "revenue_90d", "days_since_last_order"]


@pytest.mark.parametrize("instances, expected", [
    pytest.param([{"orders_90d": 2, "revenue_90d": 1.5e6, "days_since_last_order": 3}], [[2, 1.5e6, 3]], id="ep-all-set"),
    pytest.param([{"orders_90d": None, "revenue_90d": None, "days_since_last_order": None}], [[None] * 3],
                 id="ep-all-null"),
    pytest.param([{"revenue_90d": 10}], [[None, 10, None]], id="ep-missing-is-nan"),
    pytest.param([{"days_since_last_order": 0, "revenue_90d": 0, "orders_90d": 0}], [[0, 0, 0]],
                 id="ep-order-follows-model"),
    pytest.param([{}] * predictor.MAX_INSTANCES, [[None] * 3] * predictor.MAX_INSTANCES, id="bva-max-instances"),
])
def test_to_frame_valid(instances, expected):
    frame = predictor.to_frame({"instances": instances}, NAMES)
    assert list(frame.columns) == NAMES and (frame.dtypes == "float64").all()
    assert np.array_equal(frame.to_numpy(), np.array(expected, dtype="float64"), equal_nan=True)


@pytest.mark.parametrize("payload", [
    pytest.param({"instances": []}, id="bva-zero-instances"),
    pytest.param({"instances": [{}] * (predictor.MAX_INSTANCES + 1)}, id="bva-max-plus-one"),
    pytest.param({"inputs": [{}]}, id="ep-no-instances-key"),
    pytest.param([{"orders_90d": 1}], id="ep-payload-not-object"),
    pytest.param({"instances": {"orders_90d": 1}}, id="ep-instances-not-list"),
    pytest.param({"instances": [[1, 2, 3]]}, id="ep-instance-not-object"),
    pytest.param({"instances": [{"orders_90d": 1, "orders_30d": 1}]}, id="ep-unknown-feature"),
    pytest.param({"instances": [{"orders_90d": "1"}]}, id="ep-string"),
    pytest.param({"instances": [{"orders_90d": True}]}, id="ep-bool"),
    pytest.param({"instances": [{"orders_90d": math.inf}]}, id="ep-inf"),
    pytest.param({"instances": [{"orders_90d": math.nan}]}, id="ep-nan"),
    pytest.param({"instances": [{"orders_90d": 10**400}]}, id="bva-int-beyond-float"),
])
def test_to_frame_rejects(payload):
    with pytest.raises(InvalidInput):
        predictor.to_frame(payload, NAMES)


@pytest.fixture(scope="module")
def model(tmp_path_factory):
    rng = np.random.default_rng(0)
    df = pd.DataFrame(rng.normal(size=(400, 3)), columns=NAMES)
    df.loc[::7, "days_since_last_order"] = np.nan
    df[training.LABEL] = (df["orders_90d"] + rng.normal(scale=0.5, size=400) > 0).astype(int)
    clf = training.train_model(df, {"max_iter": 20})
    path = str(tmp_path_factory.mktemp("m") / "model")
    mlflow.sklearn.save_model(clf, path, skops_trusted_types=[
        "sklearn.ensemble._hist_gradient_boosting.predictor.TreePredictor"])
    served = predictor.PurchaseModel("purchase-propensity", path, "7")
    assert served.load() and served.ready
    return clf, served, df[NAMES]


def test_predict_matches_trained_model(model):
    clf, served, X = model
    rows = X.head(5).astype(object).where(X.head(5).notna(), None).to_dict("records")
    reply = served.predict({"instances": rows})
    assert reply["model_version"] == "7"
    assert np.allclose(reply["predictions"], clf.predict_proba(X.head(5))[:, 1])
    assert all(0 <= p <= 1 for p in reply["predictions"])


def test_predict_is_idempotent_and_order_free(model):
    _, served, _ = model
    row = {"days_since_last_order": None, "revenue_90d": 0.3, "orders_90d": 1.2}
    first = served.predict({"instances": [row]})
    assert served.predict({"instances": [dict(reversed(row.items()))]}) == first
