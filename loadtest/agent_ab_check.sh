#!/usr/bin/env bash
# T62 (R52): A/B test of the data agent. Arm A = data-agent, arm B = data-agent-b (temperature 0.7 instead of 0).
#   1. the A2A route is set to 50/50; the sessions of 12 questions sent with the coordinator's key show who answered
#   2. both arms answer the same 30 questions (loadtest/golden/ab-data-agent.tsv) at the same time
#   3. scores go to the Pushgateway (dashboard edai-agents), the route goes back to 100/0
# Decision rule, fixed before the run: B wins only if it answers at least 2 more questions correctly and its p95 is at most
# 20% higher; otherwise A stays. Needs the LLM. Runs in the tools image: bash infra/local/cluster.sh ab
set -uo pipefail
export LC_ALL=C.UTF-8
weights() { kubectl -n mcp patch httproute a2a-data-agent --type json -p "[
  {\"op\":\"replace\",\"path\":\"/spec/rules/0/backendRefs/0/weight\",\"value\":$1},
  {\"op\":\"replace\",\"path\":\"/spec/rules/0/backendRefs/1/weight\",\"value\":$2}]" >/dev/null; }
# No scale-down while measuring: Substrate 1.0.0 drops the question a removed worker is answering, which would count against an arm.
scale_in() { kubectl -n kagent annotate scaledobject wp-specialists --overwrite "autoscaling.keda.sh/paused-scale-in$1" >/dev/null; }
trap 'weights 100 0; scale_in -; kill $(jobs -p) 2>/dev/null' EXIT
scale_in =true && weights 50 50 && sleep 3

echo "== 12 real questions through the A2A gateway at 50/50"
kubectl -n kagent port-forward svc/kagent-controller 8085:8083 >/dev/null 2>&1 &
sessions=$(kubectl -n mcp exec -i deploy/a2a-delegate -- python - <<'PY'
import os, uuid
from concurrent.futures import ThreadPoolExecutor
import httpx
headers = {"A2A-Version": "1.0", "Authorization": "Bearer " + os.environ["EDAI_A2A_KEY"]}
def ask(customer):
    message = {"messageId": str(uuid.uuid4()), "role": "ROLE_USER",
               "parts": [{"text": f"Khách hàng {customer} có bao nhiêu đơn hàng trong 90 ngày qua?"}]}
    reply = httpx.post("http://agentgateway-mcp.agentgateway-system.svc.cluster.local/a2a/data-agent", headers=headers, timeout=90,
                       json={"jsonrpc": "2.0", "id": "1", "method": "SendMessage", "params": {"message": message}})
    body = reply.raise_for_status().json()
    assert "result" in body, body
    task = body["result"]["task"]
    assert task["status"]["state"] == "TASK_STATE_COMPLETED", task["status"]
    return task["contextId"]
with ThreadPoolExecutor(3) as pool:
    print(*pool.map(ask, range(1, 13)), sep="\n")
PY
)
arms=$(for id in $sessions; do kagent agent session get "$id" -o json --api-url http://localhost:8085 | grep -oE '"name":"data-agent(-b)?"' | head -1; done | sort | uniq -c)
echo "$arms"
# Every question answered, and each arm got at least 2 of 12 (a fair split misses that in 0.6% of runs).
(($(wc -w <<<"$sessions") == 12 && $(awk '$1 >= 2' <<<"$arms" | wc -l) == 2)) || { echo "FAIL: traffic split"; exit 1; }
[[ ${1:-} == split ]] && exit

echo "== 30 questions per arm"
PORT=8083 bash loadtest/agent_golden_check.sh data-agent ab-data-agent >/tmp/a & arm_a=$!
PORT=8084 bash loadtest/agent_golden_check.sh data-agent-b ab-data-agent >/tmp/b & arm_b=$!
wait $arm_a $arm_b # not a bare wait: the port-forward above never ends

score() { # file, variant: sets total, tools_ok, answers_ok, p50, p95 and prints the Prometheus text
  read -r passed total wrong_tools wrong_answers < <(tail -1 "$1" | sed -E 's#.*: ([0-9]+)/([0-9]+) .*tools ([0-9]+), wrong answers ([0-9]+)\)#\1 \2 \3 \4#')
  mapfile -t ms < <(awk '/^(PASS|FAIL) /{print $2}' "$1" | sort -n)
  p50=${ms[$((${#ms[@]} / 2))]} p95=${ms[$((${#ms[@]} * 95 / 100))]}
  tools_ok=$((total - wrong_tools)) answers_ok=$((total - wrong_answers))
  awk -v v="$2" -v t="$total" -v p="$passed" -v c="$tools_ok" -v a="$answers_ok" -v l="$p95" 'BEGIN {
    printf "edai_agent_ab_questions{variant=\"%s\"} %d\nedai_agent_ab_tool_accuracy{variant=\"%s\"} %.4f\n", v, t, v, c / t
    printf "edai_agent_ab_answer_accuracy{variant=\"%s\"} %.4f\nedai_agent_ab_latency_p95_seconds{variant=\"%s\"} %.3f\n", v, a / t, v, l / 1000 }' >>/tmp/metrics
}
: >/tmp/metrics
for arm in a b; do
  score "/tmp/$arm" "$arm"
  printf '%s  right tools %d/%d, right answers %d/%d, p50 %d ms, p95 %d ms\n' "$arm" "$tools_ok" "$total" "$answers_ok" "$total" "$p50" "$p95"
  declare "ok_$arm=$answers_ok" "p95_$arm=$p95" "total_$arm=$total"
  grep -A2 '^FAIL' "/tmp/$arm"
done
((total_a == 30 && total_b == 30)) || { echo "FAIL: an arm did not answer all 30 questions"; exit 1; }

kubectl -n monitoring port-forward svc/prometheus-pushgateway 9091:9091 >/dev/null 2>&1 &
sleep 3
curl -fsS --data-binary @/tmp/metrics http://localhost:9091/metrics/job/agent-ab-eval && echo "scores pushed"
if ((ok_b >= ok_a + 2 && p95_b * 100 <= p95_a * 120)); then echo "decision: B wins"; else echo "decision: keep A"; fi
