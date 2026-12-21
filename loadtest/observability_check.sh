#!/usr/bin/env bash
# T09 + T10 (R38, R39, R48, R49): logs of every namespace are searchable, a span sent to the collector shows up in Jaeger,
# and only the intended clients reach Elasticsearch and Jaeger. Run: infra/local/cluster.sh obs-check
set -uo pipefail
fail=0
check() { if [[ $2 == "$3" ]]; then echo "PASS  $1: $2"; else echo "FAIL  $1: got '$2', want '$3'"; fail=1; fi; }
es() { # es <user> <secret> <key> <curl args...>; the password goes in on stdin, not on a command line
  local user=$1 secret=$2 key=$3; shift 3
  kubectl -n logging get secret "$secret" -o "go-template=user = \"$user:{{index .data \"$key\" | base64decode}}\"" |
    kubectl -n logging exec -i edai-es-default-0 -c elasticsearch -- curl -s -K - -H 'Content-Type: application/json' "$@"
}
admin() { es elastic edai-es-elastic-user elastic "$@"; }
url=http://localhost:9200

echo "== Logs"
want=$(kubectl get pods -A --field-selector=status.phase=Running --no-headers | awk '{print $1}' | sort -u)
got=$(admin "$url/logs-k8s-*/_search?size=0&filter_path=aggregations.ns.buckets.key" \
  -d '{"aggs":{"ns":{"terms":{"field":"kubernetes.namespace_name","size":100}}}}' | grep -o '"key":"[^"]*"' | cut -d'"' -f4 | sort -u)
echo "namespaces with logs: $(echo $got)"
check "namespaces with running pods but no logs" "$(comm -23 <(echo "$want") <(echo "$got") | xargs)" ""
recent=$(admin "$url/logs-k8s-*/_count" -d '{"query":{"range":{"@timestamp":{"gte":"now-2m"}}}}' | grep -o '"count":[0-9]*' | cut -d: -f2)
check "logs from the last 2 minutes" "$([[ ${recent:-0} -gt 0 ]] && echo yes || echo no)" yes
check "JSON fields searchable (app.service)" "$(admin "$url/logs-k8s-*/_count" -d '{"query":{"prefix":{"app.service":"feature-mcp"}}}' |
  grep -q '"count":[1-9]' && echo yes || echo no)" yes
check "retention policy on the index" "$(admin "$url/logs-k8s-edai/_ilm/explain?filter_path=indices.*.policy" | grep -o 'logs-7d' | head -1)" logs-7d

echo "== Least privilege"
code=(-o /dev/null -w '%{http_code}')
check "fluent-bit reads logs" "$(es fluent-bit es-user-fluent-bit password "${code[@]}" "$url/logs-k8s-edai/_search")" 403
check "jaeger reads logs" "$(es jaeger es-user-jaeger password "${code[@]}" "$url/logs-k8s-edai/_search")" 403
check "kibana-viewer writes logs" "$(es kibana-viewer es-user-kibana-viewer password "${code[@]}" -X POST "$url/logs-k8s-edai/_doc" -d '{"@timestamp":"2026-01-01"}')" 403
check "no password" "$(kubectl -n logging exec edai-es-default-0 -c elasticsearch -- curl -s "${code[@]}" "$url")" 401
# From a pod in another namespace: 000 = blocked by NetworkPolicy.
probe() { kubectl -n mcp exec deploy/a2a-delegate -- python -c "
import socket, sys
try: socket.create_connection((sys.argv[1], int(sys.argv[2])), 3); print('open')
except OSError: print('blocked')" "$1" "$2"; }
check "mcp -> Elasticsearch" "$(probe edai-es-http.logging 9200)" blocked
check "mcp -> Jaeger UI" "$(probe jaeger.tracing 16686)" blocked
check "mcp -> collector" "$(probe otel-collector.tracing 4318)" open

echo "== Trace"
id=$(od -An -N16 -tx1 /dev/urandom | tr -d ' \n'); now=$(date +%s)
kubectl -n mcp exec deploy/a2a-delegate -- python -c "
import json, sys, urllib.request
tid, now = sys.argv[1], int(sys.argv[2]) * 10**9
body = {'resourceSpans': [{'resource': {'attributes': [{'key': 'service.name', 'value': {'stringValue': 'obs-check'}}]},
  'scopeSpans': [{'spans': [{'traceId': tid, 'spanId': tid[:16], 'name': 'test-span', 'kind': 1,
    'startTimeUnixNano': str(now), 'endTimeUnixNano': str(now + 10**6)}]}]}]}
req = urllib.request.Request('http://otel-collector.tracing:4318/v1/traces', json.dumps(body).encode(), {'Content-Type': 'application/json'})
print('collector answered', urllib.request.urlopen(req, timeout=5).status)" "$id" "$now"
found=no
for _ in {1..15}; do
  if kubectl get --raw "/api/v1/namespaces/tracing/services/jaeger:16686/proxy/api/v3/traces/$id" 2>/dev/null | grep -q test-span; then found=yes; break; fi
  sleep 2
done
check "test span in Jaeger" "$found" yes
exit $fail
