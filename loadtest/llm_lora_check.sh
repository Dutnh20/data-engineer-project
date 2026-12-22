#!/usr/bin/env bash
# T28 acceptance (R04): /v1/models through the llm-d router lists edai-sql-v1 and edai-sql-v2, and each adapter changes the
# answer (probe: loadtest/llm_lora_probe.py). Runs a throwaway pod in namespace llm with llm/ from ConfigMap llm-code
# (refreshed here). N = number of eval questions (default 6).
set -euo pipefail
cd "$(dirname "$0")"
K="kubectl --context ${KUBE_CONTEXT:-k3d-edai} -n llm"
name=llm-lora-check
$K create configmap llm-code --from-file=../llm --dry-run=client -o yaml | $K apply -f - >/dev/null
$K delete pod,configmap "$name" --ignore-not-found >/dev/null
$K create configmap "$name" --from-file=probe.py=llm_lora_probe.py >/dev/null
trap '$K delete pod,configmap "$name" --ignore-not-found --wait=false >/dev/null' EXIT
$K apply -f - >/dev/null <<EOF
apiVersion: v1
kind: Pod
metadata: {name: $name}
spec:
  restartPolicy: Never
  containers:
    - name: probe
      image: python:3.12-slim
      command: [python, -u, /probe/probe.py]
      env: [{name: PYTHONPATH, value: /app}, {name: "N", value: "${N:-6}"}]
      volumeMounts: [{name: probe, mountPath: /probe}, {name: code, mountPath: /app/llm}]
  volumes:
    - {name: probe, configMap: {name: $name}}
    - {name: code, configMap: {name: llm-code}}
EOF
$K wait pod "$name" --for=jsonpath='{.status.phase}'=Succeeded --timeout=6m >/dev/null || true
$K logs "$name"
[[ $($K get pod "$name" -o jsonpath='{.status.phase}') == Succeeded ]]
