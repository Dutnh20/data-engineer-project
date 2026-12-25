"""Dataset, time split, training and evaluation of the 7-day purchase propensity model (T24, docs/plan/06).

The KFP components in ml/pipelines/purchase_propensity.py are thin wrappers around these functions, so the logic is
unit-tested in ml/tests with plain pandas frames; only load_frame needs Feast and MinIO.
"""

import hashlib
import json
import os
import sys
import tempfile
from datetime import timedelta

import numpy as np
import pandas as pd
from sklearn.metrics import average_precision_score, log_loss, roc_auc_score
from xgboost import XGBClassifier

KEYS = ["customer_id", "event_timestamp"]
LABEL = "label"
FEATURE_SERVICE = "purchase_model_v1"  # feature_repo/definitions.py; ml-mcp reads the same service online
SKOPS_TYPES = ["xgboost.core.Booster", "xgboost.sklearn.XGBClassifier"]  # what MLflow may load from a model file


def s3():
    """The platform's object store (MinIO), with the keys of the environment."""
    import s3fs

    return s3fs.S3FileSystem(client_kwargs={"endpoint_url": os.environ.get("FEAST_S3_ENDPOINT", "http://minio:9000")})


def utc(series: pd.Series) -> pd.Series:
    """One timestamp dtype everywhere: merge_asof and Feast refuse to mix units or naive/aware."""
    return pd.to_datetime(series, utc=True).astype("datetime64[ns, UTC]")


def read_labels(fs, version: str, horizon: timedelta) -> tuple[pd.DataFrame, dict]:
    """Label table of `version`, one (customer_id, label) file per snapshot (edai_generator/labels.py), as rows of
    (customer_id, event_timestamp, label), and its marker."""
    root = f"gold/_labels/{version}"
    marker = json.loads(fs.cat_file(f"{root}/_SUCCESS.json"))
    if marker["horizon_days"] != horizon.days:
        raise ValueError(f"label version {version} has a {marker['horizon_days']}-day horizon, not {horizon.days}")
    parts = []
    for as_of, entry in zip(marker["as_of"], marker["files"], strict=True):
        with fs.open(f"{root}/{entry['path']}", "rb") as f:
            parts.append(pd.read_parquet(f, columns=["customer_id", LABEL]).assign(event_timestamp=as_of))
    rows = pd.concat(parts, ignore_index=True)
    rows["event_timestamp"] = utc(rows["event_timestamp"])
    if rows.duplicated(KEYS).any() or not rows[LABEL].isin([0, 1]).all():
        raise ValueError(f"label version {version} needs one label, 0 or 1, per customer and snapshot")
    return rows[[*KEYS, LABEL]].sort_values(KEYS).reset_index(drop=True), marker


def require_features(frame: pd.DataFrame, names: list[str]) -> None:
    """Every label must have found its feature row; a missed join would train on rows where all is missing."""
    lost = int(frame[names].isna().all(axis=1).sum())
    if lost:
        raise ValueError(f"{lost} label row(s) have no features: label version and feature version do not match")


def split_by_time(frame: pd.DataFrame, fractions=(0.7, 0.15), gap=timedelta(days=7)):
    """Train / validation / test by event time (about 70/15/15 of the snapshots).

    A row at t is labelled from (t, t + gap], so a row stays in a set only if that window ends by the first
    timestamp of the next set: no label of an earlier set is computed from the period of a later one.
    """
    times = frame["event_timestamp"].drop_duplicates().sort_values().to_list()
    val_start = times[int(len(times) * fractions[0])]
    test_start = times[int(len(times) * (fractions[0] + fractions[1]))]
    t = frame["event_timestamp"]
    parts = (frame[t + gap <= val_start], frame[(t >= val_start) & (t + gap <= test_start)], frame[t >= test_start])
    if any(p.empty for p in parts):
        raise ValueError(f"{len(times)} snapshots are too few for a time split with a {gap} gap")
    return tuple(p.reset_index(drop=True) for p in parts)


def feature_columns(frame: pd.DataFrame) -> list[str]:
    """Feature columns: every column except the keys and the label."""
    return [c for c in frame.columns if c not in (*KEYS, LABEL)]


def train_model(train: pd.DataFrame, validation: pd.DataFrame, params: dict) -> XGBClassifier:
    """Gradient boosting on CPU, stopped when the validation log-loss no longer improves. NaN (no order yet) is
    handled natively. Fitting on a DataFrame records feature_names_in_, which the predictor uses to order the named
    features ml-mcp sends. Inside an XGBoost collective (ml/distributed.py) the same call trains one common model."""
    names = feature_columns(train)
    model = XGBClassifier(tree_method="hist", grow_policy="lossguide", max_depth=0, eval_metric="logloss",
                          early_stopping_rounds=20, random_state=0, **params)
    return model.fit(train[names], train[LABEL], eval_set=[(validation[names], validation[LABEL])], verbose=False)


def evaluate(model, frame: pd.DataFrame, prior: float) -> dict:
    """Test metrics plus a baseline that always predicts the training positive rate."""
    y = frame[LABEL]
    p = model.predict_proba(frame[list(model.feature_names_in_)])[:, 1]
    base = np.full(len(y), prior)
    return {"roc_auc": float(roc_auc_score(y, p)), "pr_auc": float(average_precision_score(y, p)),
            "log_loss": float(log_loss(y, p, labels=[0, 1])),
            "baseline_log_loss": float(log_loss(y, base, labels=[0, 1])),
            "positive_rate": float(y.mean()), "rows": int(len(y))}


def describe(frame: pd.DataFrame) -> dict:
    """Row count, positive rate and snapshot time range of a split."""
    t = frame["event_timestamp"]
    return {"rows": int(len(frame)), "positive_rate": float(frame[LABEL].mean()),
            "first_snapshot": t.min().isoformat(), "last_snapshot": t.max().isoformat()}


def digest(frame: pd.DataFrame) -> str:
    """Content hash of the training frame: same digest, same data (MLflow dataset digest)."""
    return hashlib.sha256(pd.util.hash_pandas_object(frame, index=False).to_numpy().tobytes()).hexdigest()[:16]


def open_store(feat_version: str, repo_path: str = "/repo"):
    """Feast store whose offline source is `feat_version`, and the path of that source.

    The feature definitions are applied to a throwaway file registry, so a training run never repoints the shared SQL
    registry that the online store and ml-mcp read.
    """
    os.environ["FEAST_FEAT_VERSION"] = feat_version
    os.environ.pop("FEAST_CUSTOMER_FEATURES_PATH", None)
    sys.path.insert(0, repo_path)
    import definitions  # feature_repo/definitions.py: resolves the path DP3 published for feat_version
    from feast import FeatureStore, RepoConfig
    from feast.repo_config import RegistryConfig

    tmp = tempfile.mkdtemp()
    store = FeatureStore(config=RepoConfig(
        project="edai_training", provider="local", registry=RegistryConfig(path=f"{tmp}/registry.db"),
        online_store={"type": "sqlite", "path": f"{tmp}/online.db"}, offline_store={"type": "dask"},
        entity_key_serialization_version=3))
    store.apply([definitions.customer, definitions.customer_orders_90d, definitions.purchase_model_v1])
    return store, definitions.CUSTOMER_FEATURES_PATH


def load_frame(feat_version: str, horizon: timedelta, repo_path: str = "/repo"):
    """Label table of `feat_version` joined with the point-in-time features of feature service purchase_model_v1 from
    the Feast offline store. Returns (frame, info)."""
    fs = s3()
    gold_version = json.loads(fs.cat_file(f"gold/_features/{feat_version}/_SUCCESS.json"))["gold_version"]
    rows, labels = read_labels(fs, feat_version, horizon)
    store, features_path = open_store(feat_version, repo_path)
    service = store.get_feature_service(FEATURE_SERVICE)
    names = [f.name for p in service.feature_view_projections for f in p.features]
    # One snapshot per call: the Dask point-in-time join pairs every entity row with every feature row of the
    # same customer, so one call for all snapshots would build snapshots^2 rows per customer.
    # Synchronous scheduler, measured on 3 snapshots: flat 903 MiB peak and ~12.5 s per call, against a peak that
    # grew 1072 -> 1579 MiB and 13-16 s with the default threads, which also took ~7 cores of the shared node.
    import dask

    with dask.config.set(scheduler="synchronous"):
        parts = [store.get_historical_features(entity_df=batch, features=service).to_df()
                 for _, batch in rows.groupby("event_timestamp")]
    frame = pd.concat(parts)[[*KEYS, *names, LABEL]]
    frame["event_timestamp"] = utc(frame["event_timestamp"])
    frame = frame.sort_values(KEYS).reset_index(drop=True)
    require_features(frame, names)
    info = {"feat_version": feat_version, "gold_version": gold_version, "feature_service": FEATURE_SERVICE,
            "features_path": features_path, "horizon_days": horizon.days,
            "observed_until": labels["observed_until"],
            "censored_snapshots": labels["snapshots_requested"] - len(labels["as_of"]),
            "digest": digest(frame), **describe(frame)}
    return frame, info
