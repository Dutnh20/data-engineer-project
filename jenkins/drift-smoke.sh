#!/usr/bin/env bash
# Kiểm tra drift-api sau khi deploy, chạy trong image công cụ: bash jenkins/drift-smoke.sh <version model>
#   1. GET /v1/drift trả version của profile vừa đóng gói.
#   2. Đường sự kiện: gọi model thật 20 lần, KServe logger -> Knative broker -> Trigger -> /events phải tới đủ.
set -euo pipefail
version=$1
py() { kubectl -n mcp exec -i "$1" -- python - "${@:2}"; }
# Ngay sau rollout, pod cũ đang tắt vẫn có phase Running: bỏ những pod đã có deletionTimestamp.
pods() { kubectl -n mcp get pods -l app=drift-api -o go-template='{{range .items}}{{if not .metadata.deletionTimestamp}}pod/{{.metadata.name}}{{"\n"}}{{end}}{{end}}'; }
first=$(pods | head -1)
py "$first" "$version" <<'PY'
import json, sys, urllib.request
report = json.load(urllib.request.urlopen("http://127.0.0.1:8080/v1/drift", timeout=10))
print(json.dumps(report))
assert report["model_version"] == sys.argv[1], f"profile của version {report['model_version']}, cần {sys.argv[1]}"
PY
events() { # tổng số sự kiện request + response của mọi pod: mỗi pod chỉ thấy phần của nó
  for pod in $(pods); do
    py "$pod" <<'PY'
import re, urllib.request
text = urllib.request.urlopen("http://127.0.0.1:8080/metrics", timeout=10).read().decode()
print(sum(float(n) for kind, n in re.findall(r'^edai_drift_events_total\{type="(\w+)"\} (\S+)', text, re.M) if kind != "invalid"))
PY
  done | awk '{s += $1} END {print int(s)}'
}
before=$(events)
# Giá trị lấy ở ranh giới các bin của chính profile: 20 dòng này không tạo ra drift giả trong cửa sổ.
rows=$(py "$first" <<'PY'
import json
edges = {n: p["edges"] for n, p in json.load(open("/app/profile.json")).items() if n != "prediction"}
print(json.dumps([{n: e[i % len(e)] if e else None for n, e in edges.items()} for i in range(20)]))
PY
)
# Gọi model từ pod ml-mcp: service mesh từ chối mọi service khác (infra/k8s/ml/model-mesh.yaml).
py deploy/ml-mcp "$rows" <<'PY'
import json, sys, urllib.request
url = "http://purchase-propensity-predictor.kserve-models.svc.cluster.local/v1/models/purchase-propensity:predict"
for row in json.loads(sys.argv[1]):
    body = json.dumps({"instances": [row]}).encode()
    urllib.request.urlopen(urllib.request.Request(url, body, {"Content-Type": "application/json"}), timeout=10).read()
PY
for _ in $(seq 12); do
  got=$(($(events) - before))
  if ((got >= 40)); then echo "20 dự đoán -> $got sự kiện tới drift-api"; exit 0; fi
  sleep 5
done
echo "20 dự đoán nhưng chỉ $got/40 sự kiện tới drift-api" >&2
exit 1
