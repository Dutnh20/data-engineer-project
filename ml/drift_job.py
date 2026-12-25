"""Periodic drift check on the offline store, run by the Airflow DAG edai_drift (sheet final, F49).

    python -m ml.drift_job --feat-version ml_feat_v1 --pushgateway http://... --report /data/drift/<ts>.json

Compares the newest snapshot of the offline feature store, and what the production model answers for it, with the
distribution the model was tested on (drift/profile.json of its MLflow run). No labels: the real outcome is only known
7 days later. The result goes to the PushGateway (Grafana) and to stdout; the last line is "true" or "false", which the
DAG uses to decide about retraining. drift-api answers the same question for live requests, with the same formula.
"""

import argparse
import json
import os
from pathlib import Path

import pandas as pd
from prometheus_client import CollectorRegistry, Gauge, push_to_gateway

from ml import drift, training

MODEL = "purchase-propensity"


def latest_snapshot(source: str, fs) -> pd.DataFrame:
    """Customers of the newest snapshot of the feature table at `source` (s3://...), as entity rows for Feast."""
    # pyarrow wants bucket/key when it also gets a filesystem
    keys = pd.read_parquet(source.removeprefix("s3://"), columns=training.KEYS, filesystem=fs)
    rows = keys.loc[keys["event_timestamp"] == keys["event_timestamp"].max(), training.KEYS].reset_index(drop=True)
    rows["event_timestamp"] = training.utc(rows["event_timestamp"])
    return rows


def check(profile: dict, model, frame: pd.DataFrame) -> dict:
    """PSI of every feature and of the predictions, and whether any of them is above the threshold."""
    inputs = frame[list(model.feature_names_in_)]
    psi = drift.compare(profile, {**inputs, "prediction": model.predict_proba(inputs)[:, 1]})
    return {"rows": len(frame), "psi": psi, "drifted": any(value > drift.THRESHOLD for value in psi.values())}


def metrics(report: dict) -> CollectorRegistry:
    """The report as gauges for the PushGateway."""
    registry = CollectorRegistry()
    psi = Gauge("edai_drift_batch_psi", "PSI of the newest offline snapshot against the model's test period", ["feature"], registry=registry)
    for name, value in report["psi"].items():
        psi.labels(name).set(value)
    Gauge("edai_drift_batch_rows", "Rows checked", registry=registry).set(report["rows"])
    Gauge("edai_drift_batch_detected", "1 when any PSI is above the threshold", registry=registry).set(report["drifted"])
    Gauge("edai_drift_batch_info", "What was compared", ["model_version", "feat_version", "snapshot"], registry=registry).labels(
        report["model_version"], report["feat_version"], report["snapshot"][:10]).set(1)
    return registry


def main() -> None:
    """Read the offline store and the production model, compare, push, report."""
    import mlflow

    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--feat-version", required=True)
    parser.add_argument("--pushgateway", required=True)
    parser.add_argument("--report", type=Path, required=True)
    args = parser.parse_args()
    os.environ["MLFLOW_ENABLE_ARTIFACTS_PROGRESS_BAR"] = "false"

    version = mlflow.MlflowClient().get_model_version_by_alias(MODEL, "production")
    profile = json.loads(mlflow.artifacts.load_text(f"runs:/{version.run_id}/drift/profile.json"))
    model = mlflow.sklearn.load_model(f"models:/{MODEL}/{version.version}")

    store, source = training.open_store(args.feat_version)
    rows = latest_snapshot(source, training.s3())
    frame = store.get_historical_features(entity_df=rows, features=store.get_feature_service(training.FEATURE_SERVICE)).to_df()
    training.require_features(frame, list(model.feature_names_in_))

    report = {**check(profile, model, frame), "threshold": drift.THRESHOLD, "model_version": version.version,
              "feat_version": args.feat_version, "snapshot": rows["event_timestamp"][0].isoformat()}
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(report, indent=2), encoding="utf-8")
    push_to_gateway(args.pushgateway, job="edai_drift", registry=metrics(report))
    print(json.dumps(report))
    print("true" if report["drifted"] else "false")


if __name__ == "__main__":
    main()
