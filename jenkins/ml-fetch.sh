#!/usr/bin/env bash
# T57: tải model MLflow đang mang alias production vào ml/serving/model và in version ra stdout. Chạy trong image công cụ
# (tools() của jenkins/common.groovy); cùng cách với `infra/local/cluster.sh serve`, nhưng pod dùng image ml của commit
# (kéo từ registry) thay vì edai/ml:dev nạp tay vào k3d.
#   bash jenkins/ml-fetch.sh <image ml> > .ci/production.txt
set -euo pipefail
image=$1 pod="ml-fetch-${GIT_COMMIT:0:12}-$(date +%s)" model=ml/serving/model
k() { kubectl -n kubeflow "$@"; }
k run "$pod" --restart=Never --image="$image" --env=MLFLOW_TRACKING_URI=http://mlflow.ml.svc.cluster.local \
  --command -- sleep 600 >/dev/null
trap 'k delete pod "$pod" --wait=false >/dev/null' EXIT
k wait --for=condition=Ready "pod/$pod" --timeout=5m >/dev/null
fetch='import sys, mlflow; name, alias = sys.argv[1:]; '
fetch+='v = mlflow.MlflowClient().get_model_version_by_alias(name, alias).version; '
fetch+='mlflow.artifacts.download_artifacts(f"models:/{name}/{v}", dst_path="/tmp/model"); print(v)'
version=$(k exec "$pod" -- python -c "$fetch" purchase-propensity production | tr -d '\r')
[[ $version =~ ^[0-9]+$ ]] || { echo "không có version mang alias production" >&2; exit 1; }
rm -rf "$model" && mkdir -p "$model"
k exec "$pod" -- tar -C /tmp/model -cf - . | tar -C "$model" -xf -
chmod -R a+rX "$model" # tools() đặt umask 077; docker build trong Jenkins (uid khác) phải đọc được thư mục này
echo "$version"
