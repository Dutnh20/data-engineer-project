"""Smoke test của predictor purchase-propensity (T57): chạy trong pod predictor, gửi input mẫu của chính model
(/mnt/models/input_example.json, MLflow lưu cùng model) tới KServe V1 trên localhost.

    kubectl -n kserve-models exec -i deploy/purchase-propensity-predictor -- python - < jenkins/ml_smoke.py
Đạt khi mỗi dòng có một xác suất trong [0, 1] và model_version trả về đúng MODEL_VERSION của image.
In một dòng JSON; thoát mã 1 nếu sai.
"""

import json
import os
import sys
import urllib.request

with open("/mnt/models/input_example.json") as f:
    example = json.load(f)
instances = [dict(zip(example["columns"], row)) for row in example["data"]]
request = urllib.request.Request("http://localhost:8080/v1/models/purchase-propensity:predict",
                                 json.dumps({"instances": instances}).encode(), {"Content-Type": "application/json"})
with urllib.request.urlopen(request, timeout=30) as reply:
    result = json.loads(reply.read())
predictions = result.get("predictions", [])
ok = (len(predictions) == len(instances) and all(isinstance(p, float) and 0 <= p <= 1 for p in predictions)
      and result.get("model_version") == os.environ["MODEL_VERSION"])
print(json.dumps({"ok": ok, "model_version": result.get("model_version"),
                  "predictions": [round(p, 4) for p in predictions]}))
sys.exit(0 if ok else 1)
