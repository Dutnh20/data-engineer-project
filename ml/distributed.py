"""Distributed XGBoost training on Kubernetes with Kubeflow Trainer (sheet final, F24).

The KFP train step calls `fit`: it writes one shard per node to s3://ml-data/_work/<job>/, creates a TrainJob and waits.
Every pod of the TrainJob runs `python -m ml.distributed <work>`: it joins the XGBoost collective through the DMLC_*
variables Trainer sets, trains on its own shard only (the workers exchange histograms, not rows), and rank 0 saves the
model. The workers call the same training.train_model as the notebook.
"""

import json
import os
import sys
import time

import joblib
import pandas as pd

from ml import training

BUCKET = "ml-data"
GROUP = {"group": "trainer.kubeflow.org", "version": "v1alpha1", "plural": "trainjobs"}


def write_shards(fs, work: str, train: pd.DataFrame, validation: pd.DataFrame, params: dict, world: int) -> None:
    """Every world-th row to each worker, so each shard covers all days and customers alike."""
    fs.makedirs(work, exist_ok=True)
    for name, frame in (("train", train), ("validation", validation)):
        for rank in range(world):
            with fs.open(f"{work}/{name}-{rank}.parquet", "wb") as f:
                frame.iloc[rank::world].to_parquet(f, index=False)
    fs.pipe_file(f"{work}/params.json", json.dumps(params).encode())


def worker(work: str, fs, env) -> None:
    """One node: train on the shard of this rank together with the other nodes; rank 0 saves the model."""
    from xgboost import collective
    from xgboost.tracker import RabitTracker

    rank, world = int(env["DMLC_TASK_ID"]), int(env["DMLC_NUM_WORKER"])
    frames = {}
    for name in ("train", "validation"):
        with fs.open(f"{work}/{name}-{rank}.parquet", "rb") as f:
            frames[name] = pd.read_parquet(f)
    params = json.loads(fs.cat_file(f"{work}/params.json"))
    tracker = None
    if rank == 0:  # the workers meet at rank 0
        tracker = RabitTracker(host_ip="0.0.0.0", n_workers=world, port=int(env["DMLC_TRACKER_PORT"]))
        tracker.start()
    with collective.CommunicatorContext(dmlc_tracker_uri=env["DMLC_TRACKER_URI"],
                                        dmlc_tracker_port=int(env["DMLC_TRACKER_PORT"]), dmlc_task_id=str(rank)):
        started = time.monotonic()
        model = training.train_model(frames["train"], frames["validation"], params)
        print(json.dumps({"rank": collective.get_rank(), "workers": collective.get_world_size(),
                          "own_rows": len(frames["train"]), "trees": model.best_iteration + 1,
                          "seconds": round(time.monotonic() - started, 1)}), flush=True)
        if collective.get_rank() == 0:
            with fs.open(f"{work}/model.joblib", "wb") as f:
                joblib.dump(model, f)
    if tracker is not None:
        tracker.wait_for()


def train_job(name: str, image: str, work: str, nodes: int) -> dict:
    """TrainJob manifest: `nodes` pods of `image`, S3 keys from the ml-training Secret."""
    secret = [{"name": env, "valueFrom": {"secretKeyRef": {"name": "ml-training", "key": key}}}
              for env, key in (("AWS_ACCESS_KEY_ID", "s3-access-key"), ("AWS_SECRET_ACCESS_KEY", "s3-secret-key"))]
    plain = [{"name": "FEAST_S3_ENDPOINT", "value": os.environ.get("FEAST_S3_ENDPOINT", "")},
             {"name": "OMP_NUM_THREADS", "value": "2"}]  # otherwise XGBoost starts one thread per CPU of the machine
    return {"apiVersion": f"{GROUP['group']}/{GROUP['version']}", "kind": "TrainJob", "metadata": {"name": name},
            "spec": {"runtimeRef": {"name": "xgboost-distributed"},
                     "trainer": {"image": image, "command": ["python", "-m", "ml.distributed", work],
                                 "numNodes": nodes, "env": secret + plain,
                                 "resourcesPerNode": {"requests": {"cpu": "500m", "memory": "512Mi"},
                                                      "limits": {"cpu": "2", "memory": "1Gi"}}}}}


def wait(api, namespace: str, name: str, timeout: float, sleep=time.sleep, clock=time.monotonic) -> None:
    """Return when the TrainJob is Complete; raise when it is Failed or `timeout` seconds have passed."""
    deadline = clock() + timeout
    while clock() < deadline:
        job = api.get_namespaced_custom_object(namespace=namespace, name=name, **GROUP)
        for c in job.get("status", {}).get("conditions", []):
            if c["status"] == "True" and c["type"] == "Complete":
                return
            if c["status"] == "True" and c["type"] == "Failed":
                raise RuntimeError(f"TrainJob {name}: {c.get('message', 'failed')}")
        sleep(3)
    raise TimeoutError(f"TrainJob {name} not finished after {timeout:.0f} s")


def fit(train: pd.DataFrame, validation: pd.DataFrame, params: dict, name: str, image: str, nodes: int = 2,
        namespace: str = "kubeflow", timeout: float = 900):
    """Train on `nodes` pods and return the model. The TrainJob is kept, so its logs can still be read."""
    from kubernetes import client, config

    fs, work = training.s3(), f"{BUCKET}/_work/{name}"
    write_shards(fs, work, train, validation, params, nodes)
    config.load_incluster_config()
    api = client.CustomObjectsApi()
    api.create_namespaced_custom_object(namespace=namespace, body=train_job(name, image, work, nodes), **GROUP)
    try:
        wait(api, namespace, name, timeout)
        with fs.open(f"{work}/model.joblib", "rb") as f:
            return joblib.load(f)
    finally:
        fs.rm(work, recursive=True)  # copies of rows that DVC already stores


if __name__ == "__main__":
    worker(sys.argv[1], training.s3(), os.environ)
