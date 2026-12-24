#!/usr/bin/env bash
# One question to the coordinator = one trace (T45, T47, T60; R48, R49): it holds both A2A hops and every tool call, and its
# ID finds the logs of the services that took part. Needs the LLM. Runs in the tools image: infra/local/cluster.sh trace-check
set -uo pipefail
fail=0
check() { if [[ $2 == "$3" ]]; then echo "PASS  $1"; else echo "FAIL  $1: got '$2', want '$3'"; fail=1; fi; }
jaeger() { kubectl get --raw "/api/v1/namespaces/tracing/services/jaeger:16686/proxy/api/v3/traces$1" 2>/dev/null; }

kubectl -n kagent port-forward svc/kagent-controller 8083:8083 >/dev/null 2>&1 &
trap 'kill $!' EXIT
sleep 3
from=$(date -u +%Y-%m-%dT%H:%M:%SZ)
question="Khách hàng 7 có bao nhiêu đơn hàng trong 90 ngày qua, và khả năng khách này mua hàng trong 7 ngày tới là bao nhiêu?"
session=$(kagent agent session create --agent coordinator -o json | sed -n 's/.*"session":{"id":"\([^"]*\)".*/\1/p')
kagent agent invoke --session "$session" --timeout 2m -o json --task "$question" >/dev/null || fail=1

# Spans arrive in batches, so wait until the trace stops growing.
trace="" size=0
for _ in {1..10}; do
  sleep 4
  found=$(jaeger "?query.service_name=ml-rag-agent&query.start_time_min=$from&query.start_time_max=$(date -u +%Y-%m-%dT%H:%M:%SZ)&query.num_traces=1")
  [[ -n $found && ${#found} -eq $size ]] && break
  size=${#found}
done
trace=$(grep -oE '"traceId": ?"[0-9a-f]{32}"' <<<"$found" | head -1 | grep -oE '[0-9a-f]{32}')
echo "trace: ${trace:-none}, $(grep -oE '"spanId"' <<<"$found" | wc -l) spans"
has() { grep -qF -- "$1" <<<"$found" && echo yes || echo no; }
for s in kagent-controller coordinator agentgateway-mcp a2a-delegate data-agent ml-rag-agent feature-mcp ml-mcp; do
  check "service $s in the trace" "$(has "\"stringValue\":\"$s\"")" yes
done
for hop in data-agent ml-rag-agent; do check "A2A hop through the gateway to $hop" "$(has "POST /a2a/$hop/")" yes; done
for tool in a2a_delegate feature_get_user_features ml_predict_purchase; do check "tool call $tool" "$(has "execute_tool $tool")" yes; done

check "no tool arguments or results stored" "$(grep -qE 'tool_call_args|tool_response' <<<"$found" && echo stored || echo none)" none

logs=$(kubectl -n logging get secret edai-es-elastic-user -o 'go-template=user = "elastic:{{.data.elastic | base64decode}}"' |
  kubectl -n logging exec -i edai-es-default-0 -c elasticsearch -- curl -s -K - -H 'Content-Type: application/json' \
    "http://localhost:9200/logs-k8s-*/_search?size=0&filter_path=aggregations.s.buckets" \
    -d "{\"query\":{\"term\":{\"app.trace_id\":\"$trace\"}},\"aggs\":{\"s\":{\"terms\":{\"field\":\"app.service\"}}}}")
echo "logs with this trace_id: $(grep -oE '"key":"[^"]*","doc_count":[0-9]+' <<<"$logs" | sed -E 's/"key":"([^"]*)","doc_count":([0-9]+)/\1=\2/' | xargs)"
for s in a2a-delegate feature-mcp ml-mcp; do check "logs of $s found by trace_id" "$(grep -q "\"$s\"" <<<"$logs" && echo yes || echo no)" yes; done
exit $fail
