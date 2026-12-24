# 06 — ML Platform Plan (KFP, MLflow, KServe)

## Objective

`RUBRIC REQUIREMENT`:

| Row | Requirement |
|---|---|
| R13 | Kubeflow Pipelines training pipeline with at least four steps: load from the offline feature store, split, train, evaluate |
| R14 | MLflow keeps the model, data and metadata of every run, and the model is tagged `latest` / `production` automatically |
| R15 | KServe serves the model with the model-inside-image pattern, so that Agent 2 can call it (R22) |

`NOT A RUBRIC ITEM`: distributed training. The dataset (`ml_history`, 20 000 customers × daily snapshots) trains in minutes on CPU.

## Architecture

See 03 §5. The path from Feast offline store to KServe prediction:

| Step | Path |
|---|---|
| 1 | Feast offline store (Parquet on MinIO). `get_historical_features(entity_df, feature_service="purchase_model_v1")` gives point-in-time features |
| 2 | Labels from gold `fact_orders` are merged on `(customer_id, event_timestamp)` |
| 3 | KFP steps run in order: `load` → `split` → `train` → `evaluate` → `register` |
| 4 | MLflow stores the run (params, metrics, model, input dataset with its digest). Model version N of `purchase-propensity` gets alias `latest`, and also `production` if the gate passes |
| 5 | Jenkins model job (or a scripted step) pulls `models:/purchase-propensity@production` and builds the image `edai-purchase-model:<version>` with the model files inside |
| 6 | Artifact Registry stores the image |
| 7 | A KServe InferenceService (Standard mode) runs the predictor pods in `kserve-models` |
| 8 | At request time, `ml-mcp` reads online features (Feast online store, same feature service) and calls KServe `:predict` |
| 9 | The result reaches Agent 2 through agentgateway |

## Components

### Prediction task (`ARCHITECTURE DECISION`, specified earlier in `docs/customer_history_and_ml.md`)

- **Prediction:** the probability that a customer makes at least one `completed` order in the next 7 days, `(t, t + 7 days]`.
- **Entity rows:** `(customer_id, event_timestamp)` taken from the daily feature snapshots that DP3 produces with `--snapshots N`.
  Rows whose label window extends past the last observed order are dropped, so there are no false zeros.
- **Label merging:** labels are computed from gold `fact_orders` and joined to the Feast point-in-time frame on `(customer_id, event_timestamp)`.
  Only features available at `t` are used; Feast enforces this through the `event_timestamp` join.

### KFP pipeline `purchase_propensity_training` (planned under `ml/pipelines/`)

| Step (component) | Inputs | Outputs |
|---|---|---|
| `load` | `feat_version`, `gold_version`, snapshot range | Training frame (Parquet artifact); dataset digest (sha256 of the entity frame and the feature-service definition) |
| `split` | Frame | Train, validation and test sets, split by time (70/15/15 by `event_timestamp`) with a 7-day gap at each boundary so labels do not leak |
| `train` | Train and validation sets, hyperparameters | scikit-learn `HistGradientBoostingClassifier` (CPU; `ARCHITECTURE DECISION`); model artifact |
| `evaluate` | Model, test set | ROC-AUC, PR-AUC, log-loss, calibration table; comparison with a prior-rate baseline |
| `register` | Metrics, model | MLflow model version; aliases `latest` (always) and `production` (gate) |

- The rubric's minimum is 4 steps; `register` is a fifth.
- All components share one image `edai-ml` (planned `ml/Dockerfile`) and are defined as KFP lightweight Python components.
- The compiled pipeline YAML is committed so reviewers can read it.

### MLflow (R14)

- **Backend:** PostgreSQL (database `mlflow`). Artifact store: MinIO bucket `mlflow`.
- **Per run:**
  - params, metrics, model with signature and input example;
  - `mlflow.log_input` of the training dataset (name, digest, source = feature-service name + entity frame path);
  - the Parquet snapshot of the exact training frame as an artifact. This is the data versioning: the same digest means the same data;
  - tags `feat_version`, `gold_version`, `git_sha`, `kfp_run_id`.
- **Promotion gate:** alias `production` is set when the test ROC-AUC is ≥ the threshold, the test log-loss beats the
  base-rate baseline, and its log-loss / baseline ratio is ≤ that of the current `production` version (each version has its
  own test set, so raw log-losses are not comparable). (Changed in T25 from "AUC ≥ max(threshold,
  production AUC)": AUC alone promoted a 1-tree model with worse probabilities; see `docs/edai2/ml_platform.md` §4.)
  - `ASSUMPTION`: the threshold is fixed after the first baseline run.
  - `latest` always moves to the new version. MLflow reserves `latest` as an alias name, so it is a version tag that
    moves (T25).

### KServe (R15)

- KServe v0.21.0 controller in **Standard** mode (the new name of RawDeployment), set by `kserve.controller.deploymentMode=Standard`: no Knative or Istio (see 02 deltas). Needs cert-manager ≥ v1.17.0 (installed: v1.21.3).
- **Model-inside-image:**
  - the image contains the model files plus a small predictor (KServe Python `Model` subclass) that loads the scikit-learn model at start-up;
  - no storage initializer and no runtime download.
- InferenceService `purchase-propensity` in `kserve-models` uses `predictor.containers[0].image = <registry>/edai-purchase-model:<model_version>`,
  with readiness on the model endpoint and 2 replicas.
- The response carries the model version, so Agent 2 can cite which model answered.

### ml-mcp (consumer, details in 07)

Tool `predict_purchase(customer_id)`:
1. Reads the online features through `agent_customer_context`.
2. Builds the vector in the training feature order, taken from the model signature.
3. Calls KServe.
4. Returns `{probability, model_version, features_as_of}`.

If KServe is unavailable, the tool returns a typed error; it does not guess (see auto-fallback in 08).

## Dependencies

- Feast offline store and `purchase_model_v1` feature service (05, T17).
- DP3 daily snapshots on GKE (T14).
- MinIO and PostgreSQL (T11, T12).
- Artifact Registry.
- KServe needs cert-manager for its webhooks; it is already part of the base.

## Implementation tasks

T22 (MLflow), T23 (KFP), T24 (pipeline), T25 (promotion), T26 (KServe + image). Details are in 13.

## Technology choices

| Need | Choice | Why |
|---|---|---|
| Pipelines | Kubeflow Pipelines standalone (`RUBRIC REQUIREMENT`) | The full Kubeflow platform is not needed |
| Tracking / registry | MLflow (`RUBRIC REQUIREMENT`) with registry aliases | Aliases replace deprecated stages |
| Model | scikit-learn gradient boosting | CPU, fast, deterministic with a fixed `random_state` (helps R31) |
| Serving | KServe Standard mode, custom predictor image | Model-inside-image (`RUBRIC REQUIREMENT`), no serverless stack |

## Configuration requirements

- `MLFLOW_TRACKING_URI` (in-cluster Service), `MLFLOW_S3_ENDPOINT_URL` (MinIO), MinIO credentials through ESO (`edai/mlflow`).
- KFP pipeline parameters: `feat_version`, `gold_version`, `snapshot_start`, `snapshot_end`, `auc_threshold`.
- Model image tag = MLflow model version, so every image maps to exactly one registry entry.

## Testing

| Test | Location (planned) | Technique |
|---|---|---|
| Label builder: window edges at exactly 7 days; censored rows dropped | `ml/tests/test_labels.py` | BVA (R29) |
| Split: no timestamp overlap; gap respected | `ml/tests/test_split.py` | Property-based (R31) |
| Same input gives the same prediction across runs and processes | `ml/tests/test_predictor.py` | Hypothesis idempotency + CrossHair backend (R31) |
| Promotion gate: equal AUC, better, worse, no production yet | `ml/tests/test_promotion.py` | EP/BVA (R29) |
| Pipeline compiles to YAML | Jenkins stage | Static |
| Smoke: KServe `:predict` returns a probability in [0, 1] | Integration | — |

## Acceptance criteria

| Row | Criterion |
|---|---|
| R13 | The KFP UI shows a successful run with at least the 4 named steps; the pipeline code is linked |
| R14 | MLflow shows the run with params, metrics, model, logged input dataset (digest) and artifact snapshot. The registry shows version N with alias `latest`, and `production` set by the pipeline (run log proves it) |
| R15 | `kubectl get inferenceservice` is Ready; the pod's image tag equals the MLflow version; a curl to `:predict` succeeds; the YAML is linked |

## Expected evidence

Screenshots for:
- the KFP run graph;
- the MLflow run page (parameters, metrics, datasets), the model registry with aliases, and the artifact list showing the dataset snapshot;
- `kubectl get isvc,pods -n kserve-models`, and a curl prediction.

These go into `docs/edai2/ml-platform.md` (planned).
