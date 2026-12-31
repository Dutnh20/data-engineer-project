"""KServe predictor for purchase-propensity with the model inside the image (T26, R15). KServe V1 protocol, the
contract ml-mcp calls (services/ml-mcp/app/main.py):
    POST /v1/models/purchase-propensity:predict   {"instances": [{"<feature>": number | null, ...}]}
    -> {"predictions": [<probability>, ...], "model_version": "<MLflow model version>"}
    POST /v1/models/purchase-propensity:explain   same body and reply, plus why: TreeSHAP values in log-odds
    -> "explanations": [{"base": <number>, "contributions": {"<feature>": <number>, ...}}, ...]
A null or missing feature is NaN ("no data yet"), as in training. Unknown features, non-numbers and non-finite numbers
are rejected with 400, so a feature-name drift between ml-mcp and the model fails loudly instead of predicting on NaN.
The image (ml/serving/Dockerfile) holds the MLflow model at /mnt/models and its registry version in MODEL_VERSION."""

import math
import os

import mlflow.sklearn
import pandas as pd
import xgboost
from kserve import Model, ModelServer
from kserve.errors import InvalidInput

MAX_INSTANCES = 1000


def finite_number(value) -> bool:
    """True for a finite int or float; bool, NaN, infinity and strings are rejected."""
    try:
        return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)
    except OverflowError:  # an int beyond float range
        return False


def to_frame(payload, names: list[str]) -> pd.DataFrame:
    """V1 payload -> one row per instance, columns exactly `names` in that order."""
    rows = payload.get("instances") if isinstance(payload, dict) else None
    if not isinstance(rows, list) or not 1 <= len(rows) <= MAX_INSTANCES:
        raise InvalidInput(f"'instances' must be a list of 1..{MAX_INSTANCES} objects")
    for row in rows:
        if not isinstance(row, dict):
            raise InvalidInput("each instance must be an object: feature name -> number or null")
        unknown = sorted(set(row) - set(names))
        if unknown:
            raise InvalidInput(f"unknown features {unknown}; the model expects {names}")
        bad = sorted(name for name, value in row.items() if value is not None and not finite_number(value))
        if bad:
            raise InvalidInput(f"features {bad} must be finite numbers or null")
    return pd.DataFrame([[row.get(name) for name in names] for row in rows], columns=names, dtype="float64")


class PurchaseModel(Model):
    """KServe model: loads the MLflow sklearn model baked into the image, returns 7-day purchase probability."""
    def __init__(self, name: str, path: str, version: str):
        super().__init__(name)
        self.path, self.version = path, version

    def load(self) -> bool:
        """Load the model and warm it with one call so the first request is not slow; True when ready."""
        # The MLflow sklearn flavor reads MLmodel, so the skops trusted types recorded at training time apply here.
        self.clf = mlflow.sklearn.load_model(self.path)
        self.names = list(self.clf.feature_names_in_)
        self.predict({"instances": [{}]})  # the first call takes ~100x longer; ml-mcp gives up after 1 s
        self.ready = True
        return self.ready

    def predict(self, payload, headers=None, response_headers=None) -> dict:
        """Purchase probability per instance, with the model version."""
        probabilities = self.clf.predict_proba(to_frame(payload, self.names))[:, 1]
        return {"predictions": probabilities.tolist(), "model_version": self.version}

    def explain(self, payload, headers=None) -> dict:
        """The prediction plus the exact share of every feature in it (TreeSHAP): base + shares = log-odds."""
        rows = xgboost.DMatrix(to_frame(payload, self.names))
        # The same trees as predict_proba, which stops at the best iteration of early stopping.
        shares = self.clf.get_booster().predict(rows, pred_contribs=True,
                                                iteration_range=(0, self.clf.best_iteration + 1)).tolist()
        return self.predict(payload) | {"explanations": [
            {"base": row[-1], "contributions": dict(zip(self.names, row))} for row in shares]}


if __name__ == "__main__":
    version = os.environ.get("MODEL_VERSION", "")
    if not version:
        raise SystemExit("MODEL_VERSION is empty: build the image with --build-arg MODEL_VERSION=<registry version>")
    model = PurchaseModel(os.environ.get("MODEL_NAME", "purchase-propensity"),
                          os.environ.get("MODEL_DIR", "/mnt/models"), version)
    model.load()
    ModelServer().start([model])
