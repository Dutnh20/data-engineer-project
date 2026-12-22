#!/usr/bin/env bash
# T29 acceptance (R05): the LLM gateway answers 200 with a key, 401 without or with a wrong key, 451 on PII and 429 over the
# rate limit. Runs a throwaway curl pod in agentgateway-system that reads the key of client "bench" from the gateway's Secret
# (the key never appears in output or in the pod spec); the probe is loadtest/llm_gateway_probe.sh. The 429 case sends
# 1500 one-token requests: the limit is 600/min per client and per proxy replica.
set -euo pipefail
K="kubectl --context ${KUBE_CONTEXT:-k3d-edai} -n agentgateway-system"
$K rollout status deploy/agentgateway-proxy --timeout=3m >/dev/null
name=llm-gw-check
$K delete pod,configmap "$name" --ignore-not-found >/dev/null
$K create configmap "$name" --from-file=probe.sh="$(dirname "$0")/llm_gateway_probe.sh" >/dev/null
trap '$K delete pod,configmap "$name" --ignore-not-found --wait=false >/dev/null' EXIT
$K apply -f - >/dev/null <<EOF
apiVersion: v1
kind: Pod
metadata: {name: $name}
spec:
  restartPolicy: Never
  containers:
    - name: probe
      image: curlimages/curl:8.17.0
      command: [sh, /probe/probe.sh]
      env: [{name: CLIENT, valueFrom: {secretKeyRef: {name: llm-api-keys, key: bench}}}]
      volumeMounts: [{name: probe, mountPath: /probe}]
  volumes: [{name: probe, configMap: {name: $name}}]
EOF
$K wait pod "$name" --for=jsonpath='{.status.phase}'=Succeeded --timeout=4m >/dev/null || true
$K logs "$name"
[[ $($K get pod "$name" -o jsonpath='{.status.phase}') == Succeeded ]]
