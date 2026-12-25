"""ml/training.py without Feast or MinIO: label table, time split, train/evaluate, digest."""

import json
from datetime import timedelta

import fsspec
import numpy as np
import pandas as pd
import pytest

from ml import training

H = timedelta(days=7)
T0 = pd.Timestamp("2025-06-01", tz="UTC")


def frame_of(rows, columns):
    df = pd.DataFrame(rows, columns=columns)
    ts = "event_timestamp" if "event_timestamp" in df else "order_ts"
    df[ts] = training.utc(df[ts])
    return df


def label_store(tmp_path, marker=None, tables=None):
    """A published label version as `python -m edai_generator labels-upload` writes it, on the local disk."""
    tables = tables or {"2025-06-01": [(1, 0), (2, 1)], "2025-06-08": [(1, 1), (2, 0)]}
    root = tmp_path / "gold/_labels/v1"
    files = []
    for day, rows in tables.items():
        path = root / f"as_of={day}" / "labels.parquet"
        path.parent.mkdir(parents=True)
        pd.DataFrame(rows, columns=["customer_id", "label"]).to_parquet(path, index=False)
        files.append({"path": f"as_of={day}/labels.parquet"})
    (root / "_SUCCESS.json").write_text(json.dumps({
        "horizon_days": 7, "snapshots_requested": 3, "files": files,
        "as_of": [f"{day}T00:00:00+00:00" for day in tables], "observed_until": "2025-06-15T00:00:00+00:00",
        **(marker or {})}))
    return fsspec.filesystem("dir", path=str(tmp_path), fs=fsspec.filesystem("file"))


def test_label_table_gets_its_time_from_the_marker(tmp_path):
    rows, marker = training.read_labels(label_store(tmp_path), "v1", H)
    assert list(rows.columns) == [*training.KEYS, training.LABEL]
    assert rows["event_timestamp"].dtype == "datetime64[ns, UTC]"
    assert rows.set_index(training.KEYS)[training.LABEL].to_dict() == {
        (1, T0): 0, (2, T0): 1, (1, T0 + H): 1, (2, T0 + H): 0}
    assert marker["snapshots_requested"] == 3


def test_label_table_with_another_horizon_is_refused(tmp_path):
    with pytest.raises(ValueError, match="horizon"):
        training.read_labels(label_store(tmp_path, {"horizon_days": 14}), "v1", H)


@pytest.mark.parametrize("rows", [[(1, 0), (1, 1)], [(1, 2)]], ids=["duplicate-customer", "label-not-binary"])
def test_malformed_label_table_is_refused(tmp_path, rows):
    with pytest.raises(ValueError, match="label"):
        training.read_labels(label_store(tmp_path, tables={"2025-06-01": rows}), "v1", H)


def test_labels_without_features_are_refused():
    """A customer in the label table but not in the feature table would train on an all-missing row."""
    frame = weekly(2)
    training.require_features(frame, ["f_x"])
    frame.loc[3, "f_x"] = np.nan
    with pytest.raises(ValueError, match="1 label row"):
        training.require_features(frame, ["f_x"])


def weekly(n_snapshots, customers=3, seed=0):
    rng = np.random.default_rng(seed)
    rows = [(c, T0 + timedelta(days=7 * k), float(rng.random()), int(rng.integers(0, 2)))
            for k in range(n_snapshots) for c in range(1, customers + 1)]
    return frame_of(rows, [*training.KEYS, "f_x", training.LABEL])


def test_split_is_ordered_with_gap_and_loses_no_weekly_rows():
    frame = weekly(34)
    train, val, test = training.split_by_time(frame, gap=H)
    assert train["event_timestamp"].max() + H <= val["event_timestamp"].min()
    assert val["event_timestamp"].max() + H <= test["event_timestamp"].min()
    assert len(train) + len(val) + len(test) == len(frame)
    assert [p["event_timestamp"].nunique() for p in (train, val, test)] == [23, 5, 6]


def test_split_drops_rows_whose_label_window_crosses_a_boundary():
    frame = weekly(34)
    train, val, _ = training.split_by_time(frame, gap=timedelta(days=8))  # 8-day window > weekly spacing
    assert train["event_timestamp"].max() + timedelta(days=8) <= val["event_timestamp"].min()
    assert train["event_timestamp"].nunique() == 22


def test_split_refuses_too_few_snapshots():
    with pytest.raises(ValueError):
        training.split_by_time(weekly(2), gap=H)


def test_train_and_evaluate_learn_signal_and_keep_feature_names():
    rng = np.random.default_rng(1)
    n = 2000
    x = rng.random(n)
    frame = pd.DataFrame({"customer_id": np.arange(n), "event_timestamp": T0, "f_x": x,
                          "f_missing": np.where(rng.random(n) < 0.3, np.nan, rng.random(n)),
                          training.LABEL: (rng.random(n) < x).astype("int8")})
    model = training.train_model(frame[:1500], frame[1500:], {"n_estimators": 50})
    assert list(model.feature_names_in_) == ["f_x", "f_missing"]
    scores = training.evaluate(model, frame, prior=frame[training.LABEL].mean())
    assert scores["roc_auc"] > 0.7
    assert scores["log_loss"] < scores["baseline_log_loss"]
    assert scores["rows"] == n


def test_digest_is_stable_and_content_sensitive():
    frame = weekly(3)
    assert training.digest(frame) == training.digest(frame.copy())
    changed = frame.copy()
    changed.loc[0, training.LABEL] = 1 - changed.loc[0, training.LABEL]
    assert training.digest(changed) != training.digest(frame)
