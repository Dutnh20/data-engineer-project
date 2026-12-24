#!/usr/bin/env bash
# T48 acceptance (R19, R25): KEDA scales an agent WorkerPool from 2 when actors land on it and back to 2 afterwards.
# Runs in the tools image: bash infra/local/cluster.sh scale-check [pool]. Exit 1 if the pool does not follow the load.
# Load = 4 standalone sandboxes: they are Substrate Actors like agent sessions, but need no LLM.
set -euo pipefail
pool=${1:-wp-specialists}
kubectl apply -f - <<YAML
apiVersion: api.kagent.dev/v1alpha3
kind: SandboxTemplate
metadata: {name: scale-check-$pool, namespace: kagent}
spec:
  substrate:
    snapshotPolicy: {location: "s3://ate-snapshots/kagent/"}
    workerPoolRef: {name: $pool}
  workload:
    image: docker.io/curlimages/curl@sha256:935d9100e9ba842cdb060de42472c7ca90cfe9a7c96e4dacb55e79e560b3ff40 # 8.17.0
YAML
kubectl -n kagent wait "sandboxtemplate/scale-check-$pool" --for=condition=Ready --timeout=3m
kubectl -n kagent port-forward svc/kagent-controller 8083:8083 >/dev/null 2>&1 &
pf=$!
ids=()
drop_load() { for id in "${ids[@]}"; do kagent sandbox delete "$id" >/dev/null || true; done; ids=(); }
trap 'drop_load; kubectl -n kagent delete sandboxtemplate "scale-check-$pool" --wait=false >/dev/null; kill $pf' EXIT
sleep 3

start=$SECONDS
sample() { # one line per change: seconds, desired workers, worker pods, metric seen by the HPA
  local now
  now=$(kubectl -n kagent get workerpool "$pool" -o jsonpath='desired={.spec.replicas} workers={.status.replicas}')
  now+=" metric=$(kubectl -n kagent get hpa "keda-hpa-$pool" -o jsonpath='{.status.currentMetrics[0].external.current.averageValue}')"
  if [[ $now != "${last:-}" ]]; then printf '%4ds  %s\n' $((SECONDS - start)) "$now"; last=$now; fi
}
wait_for() { # target replicas, timeout in seconds
  until [[ $(kubectl -n kagent get workerpool "$pool" -o jsonpath='{.spec.replicas}/{.status.replicas}') == "$1/$1" ]]; do
    if ((SECONDS - start > $2)); then sample; echo "FAIL: $pool not at $1 workers after $2 s"; exit 1; fi
    sample
    sleep 3
  done
  sample
}
wait_for 2 60
for i in 1 2 3 4; do
  ids+=("$(kagent sandbox create "scale-check-$pool" --request-id "scale-$(date +%s)-$i" --ttl 10m -o json |
    sed -n 's/.*"id":"\([^"]*\)".*/\1/p')")
done
echo "$(printf '%4ds' $((SECONDS - start)))  load on: ${#ids[@]} actors"
kubectl -n kagent get pods -l "ate.dev/worker-pool=$pool" --no-headers
wait_for 4 150
echo "$(printf '%4ds' $((SECONDS - start)))  load off"
drop_load
wait_for 2 360
echo "PASS $pool: 2 -> 4 -> 2 workers"
