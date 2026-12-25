"""Simulated data drift from the generator configuration, and the two-column label table (sheet final, F15-F17)."""

from collections import Counter
from dataclasses import replace
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path

import duckdb
import pyarrow.parquet as pq
import pytest

from edai_generator.config import Config, load_config
from edai_generator.labels import label_times, upload_labels, write_labels
from edai_generator.model import make_order, product
from edai_generator.offline import generate
from edai_generator.validate import validate_run
from test_generator import FakeS3

CONFIGS = Path(__file__).parents[1] / "configs"
DRIFT = {"start_day": 40, "loyal_order_share": 0.3, "completed_fraction": 0.65, "quantity_multiplier": 2}
# One order every 30 minutes for about 83 days: 1,920 orders before day 40 and 2,080 from day 40 on.
CFG = Config(customers=200, products=100, orders=4000, batch_orders=1000, dimension_batch=100, history_days=100,
             order_interval_seconds=1800, schema_change_after_order=2000, min_free_gb=0)
DRIFTED = replace(CFG, drift=DRIFT)
FIRST_DRIFTED = 40 * 48 + 1


# ---- drift ----

def test_configs_without_drift_keep_the_fingerprint_of_published_runs():
    cfg = load_config(CONFIGS / "ml_history.json")
    assert cfg.fingerprint() == "6edecded9bdb8ccf3039ddaeca2e57555445fe263bbc6c8da65acbdf42353b0f"
    assert "drift" not in cfg.to_dict()


def test_drift_changes_the_fingerprint_and_is_written_to_the_config():
    assert DRIFTED.fingerprint() != CFG.fingerprint()
    assert DRIFTED.to_dict()["drift"] == DRIFT


def test_orders_before_the_start_day_are_identical():
    last_before = FIRST_DRIFTED - 1
    assert make_order(last_before, DRIFTED) == make_order(last_before, CFG)
    assert all(make_order(i, DRIFTED) == make_order(i, CFG) for i in range(1, FIRST_DRIFTED, 97))
    assert make_order(FIRST_DRIFTED, DRIFTED) != make_order(FIRST_DRIFTED, CFG)


def test_orders_after_the_start_day_follow_the_configured_behaviour():
    orders = [make_order(i, DRIFTED) for i in range(FIRST_DRIFTED, 4001)]
    loyal = sum(order["customer_id"] <= 40 for order, _, _ in orders) / len(orders)
    status = Counter(order["status"] for order, _, _ in orders)
    assert loyal == pytest.approx(0.3, abs=0.04)
    assert status["completed"] / len(orders) == pytest.approx(0.65, abs=0.04)
    assert status["pending"] / len(orders) == pytest.approx(0.05, abs=0.02)
    items = [item for _, items, _ in orders for item in items]
    assert {item["quantity"] for item in items} == {2, 4, 6}  # 1-3 without drift
    # The source contract that DP2 checks: an item is sold at the list price of its product, drift or not.
    assert all(item["unit_price"] == product(item["product_id"], CFG)["base_price"] for item in items)


def test_a_partial_drift_leaves_the_other_behaviour_unchanged():
    quantity_only = replace(CFG, drift={"start_day": 40, "quantity_multiplier": 2})
    before, after = make_order(3000, CFG), make_order(3000, quantity_only)
    assert after[0]["total_amount"] == 2 * before[0]["total_amount"]
    assert (after[0]["customer_id"], after[0]["status"]) == (before[0]["customer_id"], before[0]["status"])


@pytest.mark.parametrize("drift", [
    {"start_day": 0, "loyal_order_share": 0},                      # lower bounds
    {"start_day": 99, "loyal_order_share": 1},                     # last day of history, upper bound
    {"start_day": 1, "completed_fraction": 0},
    {"start_day": 1, "completed_fraction": 0.95},
    {"start_day": 1, "quantity_multiplier": 1},
    {"start_day": 1, "quantity_multiplier": 10},
])
def test_drift_bounds_accepted(drift):
    replace(CFG, drift=drift).validate()


@pytest.mark.parametrize("drift", [
    [],                                                            # not an object
    {"loyal_order_share": 0.3},                                    # no start day
    {"start_day": 1},                                              # nothing drifts
    {"start_day": 1, "loyal_share": 0.3},                          # unknown key
    {"start_day": -1, "loyal_order_share": 0.3},
    {"start_day": 100, "loyal_order_share": 0.3},                  # after the history
    {"start_day": 1.5, "loyal_order_share": 0.3},
    {"start_day": True, "loyal_order_share": 0.3},
    {"start_day": 1, "loyal_order_share": -0.01},
    {"start_day": 1, "loyal_order_share": 1.01},
    {"start_day": 1, "completed_fraction": 0.96},                  # 5 % stay pending
    {"start_day": 1, "quantity_multiplier": 0.99},
    {"start_day": 1, "quantity_multiplier": 10.1},
    {"start_day": 1, "quantity_multiplier": float("nan")},
    {"start_day": 1, "quantity_multiplier": "2"},
    {"start_day": 1, "quantity_multiplier": True},
])
def test_invalid_drift_rejected(drift):
    with pytest.raises(ValueError, match="drift"):
        replace(CFG, drift=drift).validate()


def test_drift_profile_is_the_ml_profile_plus_drift():
    base, drifted = load_config(CONFIGS / "ml_history.json"), load_config(CONFIGS / "ml_drift.json")
    assert replace(drifted, drift=None) == base
    # A full 90-day feature window lies after the start, so the last snapshots hold only drifted orders.
    assert drifted.drift["start_day"] * 86400 + 90 * 86400 < drifted.minimum_span_seconds


# ---- label table ----

@pytest.fixture(scope="module")
def run(tmp_path_factory):
    """A complete drifted source run, with labels for 3 weekly snapshots."""
    root = tmp_path_factory.mktemp("drift") / "source"
    generate(DRIFTED, root)
    return root


def test_a_drifted_run_passes_the_independent_validation(run):
    report = validate_run(run)
    assert report["passed"], report["failures"]


def test_label_times_match_dp3_and_drop_unobservable_windows():
    last_order = datetime(2025, 3, 24, 23, 30, tzinfo=timezone.utc)
    times = label_times(last_order, snapshots=4, step_days=7, horizon_days=7)
    # DP3 snapshots end at midnight after the last order: 03-25, 03-18, 03-11, 03-04.
    # 03-25 and 03-18 (window until 03-25 00:00) are not fully observed.
    assert [t.date().isoformat() for t in times] == ["2025-03-04", "2025-03-11"]


def test_label_window_ending_exactly_at_the_last_order_is_observed():
    last_order = datetime(2025, 3, 24, tzinfo=timezone.utc)
    assert label_times(last_order, 3, 1, 7) == []
    assert label_times(last_order, 9, 1, 7)[-1] == last_order - timedelta(days=7)


def test_label_table_has_two_columns_and_matches_the_orders(run):
    report = write_labels(run, "v1", snapshots=4, step_days=7, horizon_days=7)
    assert report["passed"] and report["snapshots"] == 2
    for as_of in report["as_of"]:
        start = datetime.fromisoformat(as_of)
        path = run / "labels" / "v1" / f"as_of={start:%Y-%m-%d}" / "labels.parquet"
        table = pq.ParquetFile(path).read()
        assert table.schema.names == ["customer_id", "label"]
        buyers = {order["customer_id"] for order, _, _ in (make_order(i, DRIFTED) for i in range(1, 4001))
                  if order["status"] == "completed" and start < order["order_ts"] <= start + timedelta(days=7)}
        assert table.to_pydict() == {"customer_id": list(range(1, 201)),
                                     "label": [int(c in buyers) for c in range(1, 201)]}


def test_labels_merge_with_features_on_id(run):
    """The documented join: one feature row per customer, one label per customer."""
    write_labels(run, "merge", snapshots=4, step_days=7, horizon_days=7)
    glob = (run / "labels/merge/*/labels.parquet").as_posix()
    rows, customers, days = duckdb.sql(
        f"SELECT count(*), count(DISTINCT customer_id), count(DISTINCT as_of) FROM read_parquet('{glob}', "
        "hive_partitioning=true)").fetchone()
    assert (rows, customers, days) == (400, 200, 2)


def test_labels_refuse_a_version_written_with_other_parameters(run):
    first = write_labels(run, "fixed", snapshots=4, step_days=7, horizon_days=7)
    assert write_labels(run, "fixed", snapshots=4, step_days=7, horizon_days=7) == first
    with pytest.raises(ValueError, match="fixed"):
        write_labels(run, "fixed", snapshots=4, step_days=7, horizon_days=3)


@pytest.mark.parametrize("kwargs", [
    {"version": "../x"}, {"version": ""}, {"snapshots": 0}, {"step_days": 0}, {"horizon_days": 0},
    {"snapshots": 1},  # the only snapshot is the last midnight: its label window is not observed
])
def test_invalid_label_requests_rejected(run, kwargs):
    with pytest.raises(ValueError):
        write_labels(run, **{"version": "bad", "snapshots": 4, "step_days": 7, "horizon_days": 7, **kwargs})
    assert not (run / "labels" / "bad").exists()


def test_upload_publishes_the_marker_last_and_never_replaces_a_version(run, monkeypatch):
    s3 = FakeS3()
    monkeypatch.setattr("edai_generator.storage.s3_client", lambda endpoint, bucket: s3)
    write_labels(run, "up", snapshots=4, step_days=7, horizon_days=7)
    report = upload_labels(run, "up", "http://minio")
    assert report["passed"] and report["uploaded_files"] == 2
    assert s3.writes[-1] == "_labels/up/_SUCCESS.json"
    marker = json.loads(s3.objects["_labels/up/_SUCCESS.json"][0])
    assert marker["horizon_days"] == 7 and len(marker["files"]) == 2
    assert all(f"_labels/up/{f['path']}" in s3.objects for f in marker["files"])

    s3.writes.clear()
    assert upload_labels(run, "up", "http://minio")["uploaded_files"] == 0
    assert s3.writes == []

    s3.objects["_labels/up/_SUCCESS.json"] = (b'{"horizon_days": 3}', {})
    with pytest.raises(ValueError, match="up"):
        upload_labels(run, "up", "http://minio")


def test_upload_refuses_a_label_file_changed_after_writing(run, monkeypatch):
    s3 = FakeS3()
    monkeypatch.setattr("edai_generator.storage.s3_client", lambda endpoint, bucket: s3)
    report = write_labels(run, "tampered", snapshots=4, step_days=7, horizon_days=7)
    (run / "labels/tampered" / report["files"][0]["path"]).write_bytes(b"x")
    with pytest.raises(ValueError, match="changed"):
        upload_labels(run, "tampered", "http://minio")
    assert "_labels/tampered/_SUCCESS.json" not in s3.objects
