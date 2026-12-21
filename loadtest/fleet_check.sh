#!/usr/bin/env bash
# R27 (T49): agent fleet on Agent Substrate. Opens SESSIONS chats with Agent 1 (each one is its own actor), runs one turn
# in each, PARALLEL at a time, then a second turn in the first session, and compares cold starts (boot from the image)
# with warm ones (restore of the agent's snapshot on a running worker), as measured by Substrate.
# Runs in the tools image: bash infra/local/cluster.sh fleet-check. Needs the agents' model. Exit 1 if a turn fails, if the
# sessions do not outnumber the workers, or if a warm start is not faster than a cold one.
set -euo pipefail
sessions=${SESSIONS:-20} parallel=${PARALLEL:-4} agent=data-agent pool=wp-specialists
kubectl -n kagent port-forward svc/kagent-controller 8083:8083 >/dev/null 2>&1 &
kubectl -n monitoring port-forward svc/kube-prometheus-stack-prometheus 9090:9090 >/dev/null 2>&1 &
trap 'kill $(jobs -p) 2>/dev/null' EXIT
sleep 3
prom() { curl -fsS --get localhost:9090/api/v1/query --data-urlencode "query=$1" | grep -oE '"value":\[[^]]*\]' | cut -d'"' -f4; }

turn() { # session id, question
  kagent agent invoke --session "$1" --timeout 2m -o json --task "$2" 2>&1 | grep -q '"state":"TASK_STATE_COMPLETED"' && echo ok || echo failed
}
open_and_ask() {
  local id
  id=$(kagent agent session create --agent $agent -o json | sed -n 's/.*"session":{"id":"\([^"]*\)".*/\1/p')
  echo "$id $(turn "$id" "Khách hàng $1 có bao nhiêu đơn hàng trong 90 ngày qua?")"
}
export -f open_and_ask turn; export agent

start=$SECONDS
(while sleep 2; do kubectl -n kagent get deploy $pool -o jsonpath='{.status.replicas}{"\n"}'; done > /tmp/workers) &
seq "$sessions" | xargs -P "$parallel" -I{} bash -c 'open_and_ask {}' > /tmp/fleet
elapsed=$((SECONDS - start))
ok=$(grep -c ' ok$' /tmp/fleet || true)
peak=$(sort -n /tmp/workers | tail -1)
echo "$ok/$sessions sessions answered in $elapsed s on at most $peak workers ($parallel turns at a time)"
again=$(turn "$(head -1 /tmp/fleet | cut -d' ' -f1)" "Còn tổng chi tiêu của khách hàng đó?")
echo "second turn in the first session: $again"

sleep 16 # one scrape interval
series() { # metric suffix, snapshot kind; successful starts of the three agents only
  echo "ate_actor_lifecycle_operation_duration_seconds_$1{ate_actor_operation_name=\"resume\",error_type=\"\",ate_snapshot_kind=\"$2\",ate_template_name=~\"(data-agent|ml-rag-agent|coordinator)-.*\"}"
}
count() { prom "sum($(series count "$1"))"; }
mean() { prom "sum($(series sum "$1")) / sum($(series count "$1"))"; }
p95() { prom "histogram_quantile(0.95, sum by (le) ($(series bucket "$1")))"; }
cold=$(mean boot) warm=$(mean latest)
printf 'cold start (boot from image):    n=%s mean=%.2f s\n' "$(count boot)" "$cold"
printf 'warm start (snapshot restore):   n=%s mean=%.2f s p95<=%.2f s\n' "$(count latest)" "$warm" "$(p95 latest)"
[[ $ok == "$sessions" && $again == ok ]] && ((sessions > peak)) && awk "BEGIN {exit !($warm < $cold)}" && echo PASS || { echo FAIL; exit 1; }
