"""Promotion gate (T25, R14). Every new model version becomes `latest`; alias `production` moves to it only when, on
its test set, it
  - ranks well enough: ROC-AUC >= min_auc,
  - beats always predicting the training positive rate: log-loss < baseline log-loss,
  - gives probabilities at least as good as the current production version: log-loss / baseline <= production's ratio.
Each version is tested on the days its own data ends with, so raw log-losses are not comparable: with more buyers in the
test set both the log-loss and the baseline go up. Their ratio is the share of the baseline's loss that is left.
Log-loss decides, not ROC-AUC: ml-mcp hands the probability itself to the agent, and AUC only scores the ranking. With
AUC alone a 1-tree model (AUC +0.0007, log-loss 0.405 vs 0.371) replaced the 200-tree one (docs/edai2/ml_platform.md).
All metrics are read from the versions' MLflow runs, so the gate compares what the registry itself records.

`production` is a registry alias (deployment fetches models:/<name>@production). MLflow reserves the alias name
`latest` (models:/<name>/latest already resolves to the newest version), so `latest` is a version tag that moves:
set on the new version and removed from the one that had it."""

AUC, LOG_LOSS, BASELINE = "test_roc_auc", "test_log_loss", "test_baseline_log_loss"


def should_promote(new: dict, min_auc: float, production: dict | None) -> bool:
    """True when the new version meets min AUC, beats its baseline and keeps no larger share of it than production."""
    # NaN compares False everywhere, so a broken metric never reaches production.
    return (new[AUC] >= min_auc and new[LOG_LOSS] < new[BASELINE]
            and (production is None or new[LOG_LOSS] / new[BASELINE] <= production[LOG_LOSS] / production[BASELINE]))


def version_metrics(client, name: str, version: str) -> dict:
    """Metrics of the run that produced version `version` of model `name`."""
    return client.get_run(client.get_model_version(name, version).run_id).data.metrics


def promote(client, name: str, version: str, min_auc: float) -> dict:
    """Apply the gate to `version` of registered model `name` with an MlflowClient; returns the decision."""
    # shortcut: read-then-set is not atomic; two runs finishing at once can both promote. Serialize runs if that matters.
    version = str(version)
    current = client.get_registered_model(name).aliases.get("production")
    production = version_metrics(client, name, current) if current else None
    new = version_metrics(client, name, version)
    passed = should_promote(new, min_auc, production)
    for old in client.search_model_versions(f"name = '{name}' and tags.latest = 'true'"):
        if old.version != version:
            client.delete_model_version_tag(name, old.version, "latest")
    client.set_model_version_tag(name, version, "latest", "true")
    if passed:
        client.set_registered_model_alias(name, "production", version)
    detail = (f"{LOG_LOSS} {new[LOG_LOSS]:.4f} vs baseline {new[BASELINE]:.4f} and production "
              f"{'none' if current is None else f'v{current} {production[LOG_LOSS]:.4f} (baseline {production[BASELINE]:.4f})'}; "
              f"{AUC} {new[AUC]:.4f} vs min_auc {min_auc}")
    decision = {"version": version, AUC: new[AUC], LOG_LOSS: new[LOG_LOSS], "min_auc": min_auc,
                "previous_production": current, "previous_production_log_loss": production[LOG_LOSS] if production else None,
                "gate": "passed" if passed else "failed", "production": version if passed else current,
                "detail": detail}
    client.set_model_version_tag(name, version, "gate", decision["gate"])
    client.set_model_version_tag(name, version, "gate_detail", detail)
    return decision
