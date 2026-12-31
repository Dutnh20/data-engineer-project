"""Batch drift check of the Airflow DAG edai_drift: which rows it reads, what it reports, what it pushes (F49)."""
import numpy as np
import pandas as pd
import pytest
from fsspec.implementations.dirfs import DirFileSystem
from fsspec.implementations.local import LocalFileSystem

from ml import drift, drift_job, training

NAMES = ["orders", "days_since"]


class Model:
    """Probability grows with the number of orders."""
    feature_names_in_ = np.array(NAMES)

    def predict_proba(self, frame):
        p = np.clip(frame["orders"].to_numpy() / 20, 0, 1)
        return np.column_stack([1 - p, p])


def features(n=1000, shift=0.0, seed=0):
    rng = np.random.default_rng(seed)
    return pd.DataFrame({"days_since": rng.integers(0, 60, n).astype(float), "orders": rng.poisson(4 + shift, n).astype(float)})


def reference():
    frame = features()
    return drift.profile({**{n: frame[n] for n in NAMES}, "prediction": Model().predict_proba(frame)[:, 1]})


def test_latest_snapshot_only(tmp_path):
    """The source is a directory of Parquet files with an s3:// address, as DP3 publishes it."""
    keys = pd.DataFrame({"customer_id": [1, 2, 1, 2, 3], "f": 0.0,
                         "event_timestamp": pd.to_datetime(["2025-11-24", "2025-11-24", "2025-12-01", "2025-12-01", "2025-12-01"], utc=True)})
    (tmp_path / "gold/feat").mkdir(parents=True)
    keys[:2].to_parquet(tmp_path / "gold/feat/part-0.parquet")
    keys[2:].to_parquet(tmp_path / "gold/feat/part-1.parquet")
    rows = drift_job.latest_snapshot("s3://gold/feat", DirFileSystem(str(tmp_path), LocalFileSystem()))
    assert rows["customer_id"].tolist() == [1, 2, 3]
    assert set(rows["event_timestamp"]) == {pd.Timestamp("2025-12-01", tz="UTC")}
    assert list(rows.columns) == training.KEYS


def test_same_distribution_is_not_drift():
    report = drift_job.check(reference(), Model(), features(seed=1))
    assert report["drifted"] is False
    assert report["rows"] == 1000
    assert set(report["psi"]) == {*NAMES, "prediction"}


def test_changed_behaviour_is_drift_in_the_feature_and_in_the_prediction():
    report = drift_job.check(reference(), Model(), features(shift=4))
    assert report["drifted"] is True
    assert report["psi"]["orders"] > drift.THRESHOLD and report["psi"]["prediction"] > drift.THRESHOLD
    assert report["psi"]["days_since"] < drift.THRESHOLD


@pytest.mark.parametrize(("psi", "drifted"), [(0.2, False), (0.2000001, True)])  # BVA: above the threshold, not at it
def test_threshold(monkeypatch, psi, drifted):
    monkeypatch.setattr(drift, "compare", lambda reference, columns: {"orders": psi})
    assert drift_job.check({}, Model(), features())["drifted"] is drifted


def test_metrics_carry_the_report():
    report = {"psi": {"orders": 0.31, "prediction": 0.05}, "rows": 20000, "drifted": True, "model_version": "13",
              "feat_version": "v1", "snapshot": "2025-12-15T00:00:00+00:00"}
    registry = drift_job.metrics(report)
    assert registry.get_sample_value("edai_drift_batch_psi", {"feature": "orders"}) == 0.31
    assert registry.get_sample_value("edai_drift_batch_rows") == 20000
    assert registry.get_sample_value("edai_drift_batch_detected") == 1
    assert registry.get_sample_value("edai_drift_batch_info", {"model_version": "13", "feat_version": "v1",
                                                               "snapshot": "2025-12-15"}) == 1
