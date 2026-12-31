#!/usr/bin/env bash
# Kiểm quyền gọi giữa các service của mesh (sheet final, F54): chỉ ServiceAccount ml-mcp gọi được model, chỉ hai lệnh cho phép, và
# không đường nào vòng qua waypoint. Mỗi dòng: ai gọi, gọi gì, mã nhận được (000 = kết nối bị ngắt) và mã mong đợi.
#   bash loadtest/mesh_check.sh
set -euo pipefail
k() { MSYS_NO_PATHCONV=1 kubectl --context k3d-edai "$@"; }
model=purchase-propensity service=purchase-propensity-predictor.kserve-models.svc.cluster.local
pod_ip=$(k -n kserve-models get pods -l app=isvc.$model-predictor -o jsonpath='{.items[0].status.podIP}')
call='
import sys, httpx
url, method = sys.argv[1:]
try:
    print(httpx.request(method, url, json={"instances": [{}]} if method == "POST" else None, timeout=5).status_code)
except httpx.HTTPError as exc:
    print("000")
'
failed=0
check() { # bên gọi (-n namespace deploy/...), method, URL, mã mong đợi, mô tả
  local got; got=$(k -n "$1" exec -i "$2" -- python - "$4" "$3" <<<"$call" | tr -d '\r')
  [[ $got == "$5" ]] && verdict=OK || { verdict=SAI failed=1; }
  printf '%-4s %-22s %-5s %-62s nhận %s, mong đợi %s  (%s)\n' "$verdict" "$1/${2#*/}" "$3" "${4#http://}" "$got" "$5" "$6"
}
check mcp deploy/ml-mcp POST "http://$service/v1/models/$model:predict" 200 "đúng danh tính, đúng lệnh"
check mcp deploy/ml-mcp GET "http://$service/v1/models/$model" 403 "đúng danh tính, lệnh không cho phép"
check mcp deploy/ml-mcp GET "http://$service/metrics" 403 "đúng danh tính, đường dẫn khác"
check mcp deploy/ml-mcp POST "http://$pod_ip:8080/v1/models/$model:predict" 000 "gọi thẳng IP pod, né waypoint"
check mcp deploy/drift-api POST "http://$service/v1/models/$model:predict" 000 "service khác cùng namespace, ngoài mesh"
check mcp deploy/drift-api POST "http://$pod_ip:8080/v1/models/$model:predict" 000 "service khác, gọi thẳng IP pod"
exit $failed
