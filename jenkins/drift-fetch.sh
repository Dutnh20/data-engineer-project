#!/usr/bin/env bash
# Tải drift/profile.json (phân phối tham chiếu) của model MLflow đang mang alias production vào services/drift-api và in
# version ra stdout. Chạy trong image công cụ: CI qua tools() của jenkins/common.groovy, local qua `cluster.sh drift`.
#   bash jenkins/drift-fetch.sh <image ml> > .ci/drift-version.txt
set -euo pipefail
fetch='import mlflow; v = mlflow.MlflowClient().get_model_version_by_alias("purchase-propensity", "production"); '
fetch+='print(v.version); print(mlflow.artifacts.load_text(f"runs:/{v.run_id}/drift/profile.json"))'
out=$(kubectl -n kubeflow run "drift-fetch-$(date +%s)" --rm -i --restart=Never --quiet --image="$1" \
  --env=MLFLOW_TRACKING_URI=http://mlflow.ml.svc.cluster.local --env=MLFLOW_ENABLE_ARTIFACTS_PROGRESS_BAR=false \
  --command -- python -c "$fetch")
version=$(head -1 <<<"$out")
[[ $version =~ ^[0-9]+$ ]] || { echo "không đọc được profile của version production: $version" >&2; exit 1; }
tail -n +2 <<<"$out" > services/drift-api/profile.json
chmod a+r services/drift-api/profile.json # tools() đặt umask 077; docker build trong Jenkins (uid khác) phải đọc được
echo "$version"
