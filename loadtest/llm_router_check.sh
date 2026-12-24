#!/usr/bin/env bash
# T27 acceptance (R03): OpenAI-compatible calls through the llm-d router (Envoy + EPP) reach vLLM.
# Runs a throwaway curl pod in namespace llm (the vLLM NetworkPolicy admits pods of its own namespace).
set -euo pipefail
K="kubectl --context ${KUBE_CONTEXT:-k3d-edai} -n llm"
router=http://llm-d-router-epp.llm.svc.cluster.local
$K run llm-check-$RANDOM --rm -i --restart=Never --image=curlimages/curl:8.17.0 --command -- sh -c "
  echo '/v1/models:'; curl -sS -w '\n  HTTP %{http_code}\n' $router/v1/models
  for i in 1 2 3; do
    echo \"/v1/chat/completions #\$i:\"
    curl -sS -o /tmp/out -w '  HTTP %{http_code}, %{time_total} s\n' $router/v1/chat/completions \
      -H 'Content-Type: application/json' \
      -d '{\"model\":\"edai-base\",\"max_tokens\":48,\"temperature\":0,
           \"messages\":[{\"role\":\"user\",\"content\":\"Trả lời ngắn: thủ đô của Việt Nam là gì?\"}]}'
    head -c 600 /tmp/out; echo
  done"
