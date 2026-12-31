#!/usr/bin/env bash
# A/B hai version của model mua hàng (sheet final, F51): version mới chạy ở InferenceService thứ hai và chỉ nhận một phần request,
# version đang phục vụ (A) không bị đụng tới. jenkins/ml-model.Jenkinsfile gọi lần lượt; chạy tay cũng được. Cần mesh
# (infra/helm/install.sh mesh).
#   model-ab.sh start <image> <phần trăm>            dựng B rồi chia request
#   model-ab.sh check <version> <phần trăm> [request] gửi request qua ml-mcp, so hai version (ml/model_ab.py), in JSON; mã 1 = không đạt
#   model-ab.sh stop                                 trả 100% request về A, xóa B
set -euo pipefail
k() { kubectl -n kserve-models "$@"; }
b=purchase-propensity-b
split() { # phần trăm cho B
  local backends="{\"name\":\"purchase-propensity-predictor\",\"port\":80,\"weight\":$((100 - $1))}"
  if (($1 > 0)); then backends+=",{\"name\":\"$b-predictor\",\"port\":80,\"weight\":$1}"; fi
  k patch httproute purchase-propensity --type=merge -p "{\"spec\":{\"rules\":[{\"backendRefs\":[$backends]}]}}"
}
case "${1:-}" in
  start)
    image=$2 percent=$3
    sed -e "s#edai/purchase-model:MODEL_VERSION#$image#" -e "s/^  name: purchase-propensity\$/  name: $b/" \
      -e 's/minReplicas: 2/minReplicas: 1/' infra/k8s/ml/purchase-propensity-isvc.yaml | k apply -f -
    k wait --for=condition=Ready "isvc/$b" --timeout=5m
    k wait "deploy/$b-predictor" --for=jsonpath='{.spec.template.spec.containers[0].image}'="$image" --timeout=3m
    k rollout status "deploy/$b-predictor" --timeout=5m
    split "$percent"
    ;;
  check) kubectl -n mcp exec -i deploy/ml-mcp -- python - "${@:2}" <ml/model_ab.py ;;
  stop)
    split 0
    k delete isvc "$b" --ignore-not-found --wait --timeout=3m
    ;;
  *) echo "usage: $0 start <image> <percent> | check <version> <percent> [requests] | stop" >&2; exit 2 ;;
esac
