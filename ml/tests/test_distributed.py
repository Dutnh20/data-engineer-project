"""ml/distributed.py: two real XGBoost workers on localhost, and the TrainJob the KFP step creates (F24)."""

import json
import multiprocessing
import socket
from types import SimpleNamespace
from unittest.mock import MagicMock

import fsspec
import joblib
import numpy as np
import pandas as pd
import pytest

from ml import distributed, training

PARAMS = {"n_estimators": 60, "learning_rate": 0.1, "max_leaves": 15}


def dataset(rows, seed):
    rng = np.random.default_rng(seed)
    x, z = rng.random(rows), rng.random(rows)
    return pd.DataFrame({"customer_id": np.arange(rows), "event_timestamp": pd.Timestamp("2025-06-01", tz="UTC"),
                         "f_x": x, "f_z": np.where(z < 0.2, np.nan, z),
                         training.LABEL: (rng.random(rows) < 0.1 + 0.6 * x).astype("int8")})


def run_worker(work, rank, world, port):
    distributed.worker(work, fsspec.filesystem("file"), {
        "DMLC_TASK_ID": str(rank), "DMLC_NUM_WORKER": str(world), "DMLC_TRACKER_URI": "127.0.0.1",
        "DMLC_TRACKER_PORT": str(port)})


def test_two_workers_train_one_model_close_to_a_single_process(tmp_path):
    train, validation, test = dataset(20_000, 0), dataset(4_000, 1), dataset(4_000, 2)
    work = str(tmp_path / "work")
    fs = fsspec.filesystem("file", auto_mkdir=True)
    distributed.write_shards(fs, work, train, validation, PARAMS, world=2)
    assert len(pd.read_parquet(f"{work}/train-0.parquet")) == len(pd.read_parquet(f"{work}/train-1.parquet")) == 10_000

    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    context = multiprocessing.get_context("spawn")
    workers = [context.Process(target=run_worker, args=(work, rank, 2, port)) for rank in range(2)]
    for w in workers:
        w.start()
    for w in workers:
        w.join(90)
    assert [w.exitcode for w in workers] == [0, 0]

    model = joblib.load(f"{work}/model.joblib")
    assert list(model.feature_names_in_) == ["f_x", "f_z"]
    prior = train[training.LABEL].mean()
    single = training.evaluate(training.train_model(train, validation, PARAMS), test, prior)
    both = training.evaluate(model, test, prior)
    # A model that had seen only its own half would still be close; what must hold is "not worse than one process".
    assert both["log_loss"] == pytest.approx(single["log_loss"], abs=0.005)
    assert both["log_loss"] < both["baseline_log_loss"]


def test_shards_are_disjoint_and_complete(tmp_path):
    train = dataset(1_001, 0)
    fs = fsspec.filesystem("file", auto_mkdir=True)
    distributed.write_shards(fs, str(tmp_path), train, train, PARAMS, world=3)
    parts = [pd.read_parquet(tmp_path / f"train-{r}.parquet") for r in range(3)]
    assert sorted(pd.concat(parts)["customer_id"]) == list(range(1_001))
    assert json.loads((tmp_path / "params.json").read_text()) == PARAMS


def api(*states):
    """Fake CustomObjectsApi whose TrainJob goes through the given condition types."""
    fake = MagicMock()
    fake.get_namespaced_custom_object.side_effect = [
        {"status": {"conditions": [{"type": s, "status": "True", "message": f"{s} message"}] if s else []}} for s in states]
    return fake


def test_train_job_runs_the_module_on_every_node():
    job = distributed.train_job("train-abc", "registry/ml:1", "ml-data/_work/train-abc", nodes=2)
    trainer = job["spec"]["trainer"]
    assert job["kind"] == "TrainJob" and job["spec"]["runtimeRef"]["name"] == "xgboost-distributed"
    assert trainer["numNodes"] == 2 and trainer["image"] == "registry/ml:1"
    assert trainer["command"] == ["python", "-m", "ml.distributed", "ml-data/_work/train-abc"]
    secrets = [e["valueFrom"]["secretKeyRef"]["name"] for e in trainer["env"] if "valueFrom" in e]
    assert secrets == ["ml-training", "ml-training"]  # never a literal key


def test_wait_returns_when_complete():
    fake = api(None, "Suspended", "Complete")
    distributed.wait(fake, "ns", "job", timeout=60, sleep=lambda s: None)
    assert fake.get_namespaced_custom_object.call_count == 3


def test_wait_raises_when_the_job_failed():
    with pytest.raises(RuntimeError, match="Failed message"):
        distributed.wait(api(None, "Failed"), "ns", "job", timeout=60, sleep=lambda s: None)


def test_wait_times_out():
    clock = SimpleNamespace(now=0.0)
    fake = MagicMock()
    fake.get_namespaced_custom_object.return_value = {}
    with pytest.raises(TimeoutError):
        distributed.wait(fake, "ns", "job", timeout=10, sleep=lambda s: setattr(clock, "now", clock.now + s),
                         clock=lambda: clock.now)
