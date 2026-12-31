"""KFP pipeline purchase-propensity-training (T24, R13): load_data -> split_data -> train_model -> evaluate_model
-> register_model -> promote_model (T25, R14). Every step runs in the edai/ml image (ml/Dockerfile) and calls
the modules of ml/. train_model trains on several pods through Kubeflow Trainer (ml/distributed.py), and load_data
stores the training frame as an incremental DVC version (ml/data_version.py).

    python -m ml.pipelines.purchase_propensity compile ml/pipelines/purchase_propensity.yaml
    python -m ml.pipelines.purchase_propensity submit [--feat-version ml_feat_v1 ...]   # in-cluster, see below
Local: `infra/local/cluster.sh train` builds the image, loads it into k3d and runs `submit` from a pod.
"""

import argparse
import functools
import json
import os

from kfp import compiler, dsl, kubernetes
from kfp.dsl import Dataset, Input, Metrics, Model, Output

IMAGE = os.environ.get("EDAI_ML_IMAGE", "edai/ml:dev")
MINIO = "http://minio.data.svc.cluster.local:9000"
MLFLOW = "http://mlflow.ml.svc.cluster.local"
# kfp is already in the image: no pip install at run time, so steps need no Internet access.
component = functools.partial(dsl.component, base_image=IMAGE, install_kfp_package=False)


@component
def load_data(feat_version: str, horizon_days: int, frame: Output[Dataset]) -> str:
    """Label table joined with point-in-time features (Feast offline store, feature service purchase_model_v1), stored
    as a DVC version: only the snapshots that changed since earlier versions are uploaded."""
    import json
    import os
    from datetime import timedelta

    from ml import data_version, training

    df, info = training.load_frame(feat_version, timedelta(days=horizon_days))
    df.to_parquet(frame.path, index=False)
    version = data_version.push(df, "s3://ml-data/dvc", os.environ["FEAST_S3_ENDPOINT"])
    print(json.dumps({"data_version": version["version"], "files": version["files"], "uploaded": version["pushed"]}))
    info["dvc"] = version
    frame.metadata.update({**info, "dvc": version["version"]})
    return json.dumps(info)


@component
def split_data(frame: Input[Dataset], gap_days: int, train: Output[Dataset], validation: Output[Dataset],
               test: Output[Dataset]):
    """Time split 70/15/15 of the snapshots, with a label-window gap between the sets."""
    from datetime import timedelta

    import pandas as pd

    from ml import training

    parts = training.split_by_time(pd.read_parquet(frame.path), gap=timedelta(days=gap_days))
    for out, part in zip((train, validation, test), parts):
        part.to_parquet(out.path, index=False)
        out.metadata.update(training.describe(part))


@component
def train_model(train: Input[Dataset], validation: Input[Dataset], n_estimators: int, learning_rate: float,
                max_leaves: int, nodes: int, image: str, kfp_run_id: str, model: Output[Model],
                metrics: Output[Metrics]):
    """Distributed XGBoost: a TrainJob with `nodes` pods, each on its own shard; validation metrics for the KFP UI."""
    import joblib
    import pandas as pd

    from ml import distributed, training

    fit, val = pd.read_parquet(train.path), pd.read_parquet(validation.path)
    clf = distributed.fit(fit, val, {"n_estimators": n_estimators, "learning_rate": learning_rate,
                                     "max_leaves": max_leaves}, f"train-{kfp_run_id[:13]}", image, nodes)
    scores = training.evaluate(clf, val, prior=fit[training.LABEL].mean())
    joblib.dump(clf, model.path)
    model.metadata.update({"framework": "xgboost", "nodes": nodes, "trees": clf.best_iteration + 1,
                           "features": list(clf.feature_names_in_)})
    for name in ("roc_auc", "pr_auc", "log_loss"):
        metrics.log_metric(f"validation_{name}", scores[name])


@component
def evaluate_model(model: Input[Model], train: Input[Dataset], test: Input[Dataset], metrics: Output[Metrics]) -> str:
    """Test metrics, compared with always predicting the training positive rate."""
    import json

    import joblib
    import pandas as pd

    from ml import training

    prior = pd.read_parquet(train.path, columns=[training.LABEL])[training.LABEL].mean()
    scores = training.evaluate(joblib.load(model.path), pd.read_parquet(test.path), prior)
    for name, value in scores.items():
        metrics.log_metric(f"test_{name}", value)
    return json.dumps(scores)


@component
def register_model(model: Input[Model], frame: Input[Dataset], test: Input[Dataset], dataset_info: str,
                   test_metrics: str, model_name: str, kfp_run_id: str) -> str:
    """MLflow run (params, test metrics, training dataset with digest and DVC pointer, drift profile) and a new version
    of the registered model. Returns the version."""
    import json

    import joblib
    import mlflow
    import pandas as pd
    from mlflow.models import infer_signature

    from ml import drift, training

    info, scores = json.loads(dataset_info), json.loads(test_metrics)
    clf, df = joblib.load(model.path), pd.read_parquet(frame.path)
    seen = pd.read_parquet(test.path)[list(clf.feature_names_in_)]
    mlflow.set_experiment(model_name)
    with mlflow.start_run(run_name=f"kfp-{kfp_run_id[:8]}"):
        mlflow.set_tags({"kfp_run_id": kfp_run_id, "feat_version": info["feat_version"],
                         "gold_version": info["gold_version"], "feature_service": info["feature_service"],
                         "data_version": info["dvc"]["version"]})
        mlflow.log_params({**{k: v for k, v in clf.get_params().items() if v is not None},
                           "trees": clf.best_iteration + 1, "train_nodes": model.metadata["nodes"],
                           "horizon_days": info["horizon_days"],
                           "snapshots": f"{info['first_snapshot']}..{info['last_snapshot']}"})
        mlflow.log_metrics({f"test_{k}": v for k, v in scores.items()})
        mlflow.log_input(mlflow.data.from_pandas(df, source=info["features_path"], targets=training.LABEL,
                                                 name=f"{info['feature_service']}@{info['feat_version']}",
                                                 digest=info["digest"]), context="training")
        # The exact rows behind the digest: ml.data_version.pull(<this file>) restores them.
        mlflow.log_text(info["dvc"]["pointer"], "dataset/training_frame.dvc")
        # Drift (drift-api, DAG edai_drift) is measured against the test period: the days on which the quality above
        # was measured. The training period is not a fair reference: days_since_last_order grows with the length of
        # the history, and its PSI against the training period is above the threshold without any real drift.
        mlflow.log_dict(drift.profile({**seen, "prediction": clf.predict_proba(seen)[:, 1]}), "drift/profile.json")
        # MLflow loads only trusted types from a model file. This one is written by this step into our own MLflow;
        # MLmodel records the types for the loader (T26).
        logged = mlflow.sklearn.log_model(
            clf, name="model", registered_model_name=model_name, input_example=seen.head(3),
            signature=infer_signature(seen.head(200), clf.predict_proba(seen.head(200))[:, 1]),
            skops_trusted_types=training.SKOPS_TYPES)
    return str(logged.registered_model_version)


@component
def promote_model(model_name: str, version: str, min_auc: float) -> str:
    """Promotion gate (T25, R14): tag latest always; alias production only if test ROC-AUC >= min_auc, test
    log-loss beats the base-rate baseline and is <= the current production version's. Returns the decision as JSON."""
    import json

    from mlflow import MlflowClient

    from ml import promotion

    decision = json.dumps(promotion.promote(MlflowClient(), model_name, version, min_auc))
    print(decision)
    return decision


@dsl.pipeline(name="purchase-propensity-training",
              description="7-day purchase propensity: Feast offline store -> time split -> train -> evaluate -> MLflow"
                          " -> promotion gate")
def purchase_propensity(feat_version: str = "ml_feat_v1", horizon_days: int = 7, n_estimators: int = 400,
                        learning_rate: float = 0.05, max_leaves: int = 15, nodes: int = 2,
                        model_name: str = "purchase-propensity", min_auc: float = 0.65):
    """KFP pipeline: load from the Feast offline store, split by time, train, evaluate, then promote."""
    data = load_data(feat_version=feat_version, horizon_days=horizon_days)
    data.set_memory_request("1Gi").set_memory_limit("2Gi")  # measured peak ~0.9 GiB per point-in-time join
    parts = split_data(frame=data.outputs["frame"], gap_days=horizon_days)
    fit = train_model(train=parts.outputs["train"], validation=parts.outputs["validation"], n_estimators=n_estimators,
                      learning_rate=learning_rate, max_leaves=max_leaves, nodes=nodes, image=IMAGE,
                      kfp_run_id=dsl.PIPELINE_JOB_ID_PLACEHOLDER)
    scores = evaluate_model(model=fit.outputs["model"], train=parts.outputs["train"], test=parts.outputs["test"])
    register = register_model(model=fit.outputs["model"], frame=data.outputs["frame"], test=parts.outputs["test"],
                              dataset_info=data.outputs["Output"], test_metrics=scores.outputs["Output"],
                              model_name=model_name, kfp_run_id=dsl.PIPELINE_JOB_ID_PLACEHOLDER)
    gate = promote_model(model_name=model_name, version=register.output, min_auc=min_auc)
    for task in (data, fit):
        task.set_env_variable("FEAST_S3_ENDPOINT", MINIO)
        kubernetes.use_secret_as_env(task, secret_name="ml-training", secret_key_to_env={
            "s3-access-key": "AWS_ACCESS_KEY_ID", "s3-secret-key": "AWS_SECRET_ACCESS_KEY"})
    for task in (register, gate):
        task.set_env_variable("MLFLOW_TRACKING_URI", MLFLOW)
    for task in (parts, fit, scores, register, gate):
        task.set_memory_request("512Mi").set_memory_limit("2Gi")


def submit(host: str, arguments: dict, timeout: int) -> None:
    """Submit a run to KFP at `host` and wait up to `timeout` seconds; raise unless it succeeds."""
    import kfp

    client = kfp.Client(host=host)
    run = client.create_run_from_pipeline_func(
        purchase_propensity, arguments=arguments, experiment_name="purchase-propensity",
        run_name=f"train-{arguments['feat_version']}",
        enable_caching=False)  # same image tag after a code change would otherwise reuse stale step outputs
    done = client.wait_for_run_completion(run.run_id, timeout=timeout)
    steps = {t.display_name: t.state for t in done.run_details.task_details
             if t.display_name in {"load-data", "split-data", "train-model", "evaluate-model", "register-model",
                                   "promote-model"}}
    print(json.dumps({"run_id": run.run_id, "state": done.state, "steps": steps}))
    if done.state != "SUCCEEDED":
        raise SystemExit(1)


def main() -> None:
    """CLI: `compile <path>` to YAML, or `submit` a run."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("compile").add_argument("path")
    run = sub.add_parser("submit")
    run.add_argument("--host", default="http://ml-pipeline.kubeflow.svc.cluster.local:8888")
    run.add_argument("--feat-version", default="ml_feat_v1")
    run.add_argument("--horizon-days", type=int, default=7)
    run.add_argument("--n-estimators", type=int, default=400)
    run.add_argument("--timeout", type=int, default=3600)
    args = parser.parse_args()
    if args.command == "compile":
        compiler.Compiler().compile(purchase_propensity, args.path)
    else:
        submit(args.host, {"feat_version": args.feat_version, "horizon_days": args.horizon_days,
                           "n_estimators": args.n_estimators}, args.timeout)


if __name__ == "__main__":
    main()
