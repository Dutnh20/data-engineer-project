#!/usr/bin/env bash
# T64 (R57): four faults, each without and with the protection that should absorb it.
#   E1 kill a feature-mcp pod twice          1 replica                      vs 2 replicas
#   E2 online store 2 s slower               no fallback                    vs last known values (stale: true)
#   E3 one predictor pod loses its network   1 replica                      vs 2 replicas
#   E4 rolling update                        1 replica, stops before start  vs 2 replicas, starts before stop
# E1, E2, E4: Locust, 20 users over https://api.edai.localhost. E3: loadtest/tool_probe.py inside ml-mcp.
# Run it as `cluster.sh chaos [e1|e2|e3|e4]`: that installs Chaos Mesh and removes it afterwards. Exit 1 if a protected run
# misses its pass condition. Needs python with loadtest/requirements.txt (PYTHON=...).
set -uo pipefail
cd "$(dirname "$0")/.."
: "${EDAI_API_KEY:?}"
k() { kubectl --context k3d-edai "$@"; }
chaos=infra/k8s/chaos

replicas=$(k -n mcp get deploy feature-mcp -o jsonpath='{.spec.replicas}')
read -r min max < <(k -n kserve-models get isvc purchase-propensity -o jsonpath='{.spec.predictor.minReplicas} {.spec.predictor.maxReplicas}{"\n"}')
predictors() { k -n kserve-models patch isvc purchase-propensity --type merge -p "{\"spec\":{\"predictor\":{\"minReplicas\":$1,\"maxReplicas\":$2}}}" >/dev/null; }
restore() {
  k delete -f "$chaos" --ignore-not-found --timeout=60s >/dev/null
  k -n mcp set env deploy/feature-mcp EDAI_FALLBACK_ENABLED- >/dev/null
  k -n mcp patch deploy feature-mcp -p "{\"spec\":{\"replicas\":$replicas,\"strategy\":{\"rollingUpdate\":{\"maxSurge\":1,\"maxUnavailable\":0}}}}" >/dev/null
  predictors "$min" "$max"
}
trap restore EXIT

feature() { # replicas, fallback, maxUnavailable
  k -n mcp patch deploy feature-mcp -p "{\"spec\":{\"replicas\":$1,\"strategy\":{\"rollingUpdate\":{\"maxSurge\":$((1 - $3)),\"maxUnavailable\":$3}},
    \"template\":{\"spec\":{\"containers\":[{\"name\":\"feature-mcp\",\"env\":[{\"name\":\"EDAI_FALLBACK_ENABLED\",\"value\":\"$2\"}]}]}}}}" >/dev/null
  k -n mcp rollout status deploy feature-mcp --timeout=2m >/dev/null
}
inject() { # file: create the fault again and wait until it is really in place
  k delete -f "$chaos/$1" --ignore-not-found --timeout=60s >/dev/null
  k apply -f "$chaos/$1" >/dev/null
  k wait -f "$chaos/$1" --for=condition=AllInjected --timeout=20s >/dev/null || echo "FAIL: $1 was not injected"
}
load() { # users, seconds: prints "<requests> <failure %> <p95 ms>", and the kinds of failure on stderr
  local log
  log=$("${PYTHON:-python}" -m locust -f loadtest/locustfile.py --headless --only-summary -u "$1" -r "$1" -t "$2s" --host https://api.edai.localhost 2>&1)
  sed -nE 's/^([0-9]+) +GET ([^:]+): (.*[^ ]) *$/       \1 x \2: \3/p' <<<"$log" >&2
  sed -nE 's/^SLA p95 ([0-9.]+) ms.*failures ([0-9.]+)%.*, ([0-9]+) requests.*/\3 \2 \1/p' <<<"$log"
}
fallbacks() { # answers served from the last known values, over all feature-mcp pods
  for pod in $(k -n mcp get pods -l app=feature-mcp -o jsonpath='{.items[*].metadata.name}'); do
    MSYS_NO_PATHCONV=1 k get --raw "/api/v1/namespaces/mcp/pods/$pod:8080/proxy/metrics"
  done | awk '/^edai_mcp_tool_errors_total.*fallback_used/ {s += $NF} END {print s + 0}'
}
report() { # experiment, protected (yes|no), requests, failure %, p95, pass condition (awk over n, fail, p95), note
  local verdict="    " # an unprotected run only shows what the fault does
  if [[ $2 == yes ]]; then verdict=$(awk -v n="$3" -v fail="$4" -v p95="$5" "BEGIN {print (n > 0 && ($6)) ? \"PASS\" : \"FAIL\"}"); fi
  printf '%s %s protection %-3s  %5d requests  %6.2f%% failed  p95 %5d ms  %s\n' "$verdict" "$1" "$2" "$3" "$4" "$5" "${7:-}"
}

e1() {
  for protected in no yes; do
    feature "$([[ $protected == yes ]] && echo 2 || echo 1)" true 0
    { sleep 8; inject e1-pod-kill.yaml; sleep 28; inject e1-pod-kill.yaml; } &
    injector=$! # the process substitutions below change $!
    read -r n fail p95 < <(load 20 70)
    wait $injector
    report E1 $protected "${n:-0}" "${fail:-100}" "${p95:-0}" "fail <= 1 && p95 <= 300"
  done
}
e2() {
  for protected in no yes; do
    feature 2 "$([[ $protected == yes ]] && echo true || echo false)" 0
    export EDAI_KEYS=20 # the fallback only knows what a replica has read before: a small hot set, read here first
    load 100 12 >/dev/null
    inject e2-store-delay.yaml
    before=$(fallbacks)
    read -r n fail p95 < <(load 20 30)
    report E2 $protected "${n:-0}" "${fail:-100}" "${p95:-0}" "fail <= 1 && $(($(fallbacks) - before)) > 0" "stale answers: $(($(fallbacks) - before))"
    unset EDAI_KEYS
    k delete -f "$chaos/e2-store-delay.yaml" --timeout=60s >/dev/null
  done
}
e3() {
  for protected in no yes; do
    count=$([[ $protected == yes ]] && echo 2 || echo 1)
    predictors "$count" "$count" # min = max: the autoscaler must not move them
    until [[ $(k -n kserve-models get pods --no-headers | grep -c .) == "$count" && $(k -n kserve-models get pods --no-headers | grep -cE ' ([0-9]+)/\1 ') == "$count" ]]; do sleep 2; done
    k -n mcp rollout restart deploy ml-mcp >/dev/null # fresh connections, spread over all predictor pods
    k -n mcp rollout status deploy ml-mcp --timeout=2m >/dev/null
    { sleep 5; inject e3-predictor-partition.yaml; } &
    injector=$!
    result=$(k -n mcp exec -i deploy/ml-mcp -- python - 40 <loadtest/tool_probe.py)
    wait $injector
    read -r n failed p95 < <(sed -E 's/.*"calls": ([0-9]+), "failed": ([0-9]+), "p95_ms": ([0-9]+).*/\1 \2 \3/' <<<"$result")
    typed=$(sed -nE 's/.*purchase model unavailable, no prediction made": ([0-9]+).*/\1/p' <<<"$result") # the agent can tell the user
    report E3 $protected "${n:-0}" "$(awk -v n="${n:-0}" -v f="${failed:-0}" 'BEGIN {print n ? 100 * f / n : 100}')" "${p95:-0}" \
      "fail <= 1 && ${typed:-0} == ${failed:-1}" "typed as model_unavailable: ${typed:-0}/${failed:-?}"
    k delete -f "$chaos/e3-predictor-partition.yaml" --timeout=60s >/dev/null
  done
}
e4() {
  for protected in no yes; do
    if [[ $protected == yes ]]; then feature 2 true 0; else feature 1 true 1; fi
    { sleep 5; k -n mcp rollout restart deploy feature-mcp >/dev/null; k -n mcp rollout status deploy feature-mcp --timeout=45s >/dev/null || echo "FAIL: rollout did not finish under load"; } &
    injector=$!
    read -r n fail p95 < <(load 20 60)
    wait $injector
    report E4 $protected "${n:-0}" "${fail:-100}" "${p95:-0}" "fail == 0"
  done
}

out=$(mktemp)
if [[ ${1:-all} == all ]]; then
  { e1; e2; e4; } 2>&1 | tee -a "$out" & # one target: one fault at a time
  feature_lane=$!
  e3 2>&1 | tee -a "$out" & # shares nothing with the other lane
  wait $feature_lane $!
else
  "$1" 2>&1 | tee -a "$out"
fi
! grep -q FAIL "$out"
