"""ml/training.py without Feast or MinIO: labels, time split, train/evaluate, digest."""

from datetime import timedelta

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


def labels(orders, entities=None, horizon=H):
    entities = entities if entities is not None else frame_of([(1, T0)], training.KEYS)
    end = (2, T0 + timedelta(days=30), False)  # another customer's order keeps the data observed past the window
    out = training.label_rows(entities, frame_of([*orders, end], ["customer_id", "order_ts", "is_completed"]), horizon)
    return dict(zip(out["event_timestamp"], out[training.LABEL]))


@pytest.mark.parametrize("offset, completed, expected", [
    (timedelta(0), True, 0),                      # at t: already known at prediction time, not the future
    (timedelta(microseconds=1), True, 1),         # just after t
    (H, True, 1),                                 # last instant of (t, t + 7d]
    (H + timedelta(microseconds=1), True, 0),     # just outside
    (timedelta(days=3), False, 0),                # not completed: not a purchase
    (-timedelta(days=1), True, 0),                # before t
])
def test_label_window_edges(offset, completed, expected):
    assert labels([(1, T0 + offset, completed)])[T0] == expected


def test_customer_without_orders_is_zero():
    assert labels([])[T0] == 0


def test_unobservable_rows_are_dropped_not_zero():
    orders = frame_of([(1, T0 + timedelta(days=2), True), (2, T0 + H, False)], ["customer_id", "order_ts", "is_completed"])
    late = T0 + timedelta(microseconds=1)
    entities = frame_of([(1, T0), (1, late)], training.KEYS)
    out = training.label_rows(entities, orders, H)
    assert out["event_timestamp"].tolist() == [T0]  # T0 + 7d == last order: kept; one microsecond later: dropped
    assert out[training.LABEL].tolist() == [1]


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
    model = training.train_model(frame, {"max_iter": 50})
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
