"""Dataset, labels, time split, training and evaluation of the 7-day purchase propensity model (T24, docs/plan/06).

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
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.metrics import average_precision_score, log_loss, roc_auc_score

KEYS = ["customer_id", "event_timestamp"]
LABEL = "label"
FEATURE_SERVICE = "purchase_model_v1"  # feature_repo/definitions.py; ml-mcp reads the same service online


def utc(series: pd.Series) -> pd.Series:
    """One timestamp dtype everywhere: merge_asof and Feast refuse to mix units or naive/aware."""
    return pd.to_datetime(series, utc=True).astype("datetime64[ns, UTC]")


def label_rows(entities: pd.DataFrame, orders: pd.DataFrame, horizon: timedelta) -> pd.DataFrame:
    """label = 1 when the customer has a completed order in (t, t + horizon].

    Rows whose window ends after the last order in the data are dropped: their label is not observable yet, and
    calling them 0 would teach the model that the most recent customers never buy.
    """
    observed_until = orders["order_ts"].max()
    rows = entities[entities["event_timestamp"] + horizon <= observed_until].sort_values("event_timestamp")
    done = orders.loc[orders["is_completed"], ["customer_id", "order_ts"]].sort_values("order_ts")
    nxt = pd.merge_asof(rows, done, left_on="event_timestamp", right_on="order_ts", by="customer_id",
                        direction="forward", allow_exact_matches=False)  # first completed order strictly after t
    nxt[LABEL] = (nxt["order_ts"] <= nxt["event_timestamp"] + horizon).astype("int8")  # NaT (none) -> 0
    return nxt.drop(columns="order_ts").sort_values(KEYS).reset_index(drop=True)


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


def train_model(train: pd.DataFrame, params: dict) -> HistGradientBoostingClassifier:
    """Gradient boosting on CPU; NaN (no order yet) is handled natively. Fitting on a DataFrame records
    feature_names_in_, which the predictor uses to order the named features ml-mcp sends."""
    model = HistGradientBoostingClassifier(random_state=0, **params)
    return model.fit(train[feature_columns(train)], train[LABEL])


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


def load_frame(feat_version: str, horizon: timedelta, repo_path: str = "/repo"):
    """Point-in-time features of feature service purchase_model_v1 from the Feast offline store, plus labels
    from the Gold fact_orders that the DP3 feature version was built from. Returns (frame, info).

    The feature definitions are applied to a throwaway file registry with the source path of `feat_version`, so
    a training run never repoints the shared SQL registry that the online store and ml-mcp read.
    """
    os.environ["FEAST_FEAT_VERSION"] = feat_version
    os.environ.pop("FEAST_CUSTOMER_FEATURES_PATH", None)
    sys.path.insert(0, repo_path)
    import definitions  # feature_repo/definitions.py: resolves the path DP3 published for feat_version
    import s3fs
    from feast import FeatureStore, RepoConfig
    from feast.repo_config import RegistryConfig

    fs = s3fs.S3FileSystem(client_kwargs={"endpoint_url": definitions.S3_ENDPOINT})
    gold_version = json.loads(fs.cat(f"gold/_features/{feat_version}/_SUCCESS.json"))["gold_version"]
    tables = json.loads(fs.cat(f"gold/{gold_version}/_SUCCESS.json"))["tables"]

    def read(path, columns):
        return pd.read_parquet(path.split("://", 1)[-1], columns=columns, filesystem=fs)

    orders = read(tables["fact_orders"], ["customer_sk", "order_ts", "is_completed"]).merge(
        read(tables["dim_customer"], ["customer_sk", "customer_id"]), on="customer_sk")  # SCD2: sk -> customer
    orders["order_ts"] = utc(orders["order_ts"])
    entities = read(definitions.CUSTOMER_FEATURES_PATH, KEYS)
    entities["event_timestamp"] = utc(entities["event_timestamp"])
    rows = label_rows(entities, orders, horizon)

    tmp = tempfile.mkdtemp()
    store = FeatureStore(config=RepoConfig(
        project="edai_training", provider="local", registry=RegistryConfig(path=f"{tmp}/registry.db"),
        online_store={"type": "sqlite", "path": f"{tmp}/online.db"}, offline_store={"type": "dask"},
        entity_key_serialization_version=3))
    store.apply([definitions.customer, definitions.customer_orders_90d, definitions.purchase_model_v1])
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
    info = {"feat_version": feat_version, "gold_version": gold_version, "feature_service": FEATURE_SERVICE,
            "features_path": definitions.CUSTOMER_FEATURES_PATH, "horizon_days": horizon.days,
            "observed_until": orders["order_ts"].max().isoformat(),
            "censored_rows": int(len(entities) - len(rows)), "digest": digest(frame), **describe(frame)}
    return frame, info
