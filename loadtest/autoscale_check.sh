#!/usr/bin/env bash
# Thử autoscale theo request của hai Web API (sheet final, F08, F09): gửi RATE request/giây vào ml-mcp trong SECONDS_ON giây, ghi số
# pod của ml-mcp và drift-api mỗi 10 giây, rồi chờ cả hai về mức tối thiểu. Mỗi dự đoán tạo hai sự kiện nên drift-api nhận gấp đôi.
# Máy tạo tải là một pod ở namespace ingress (NetworkPolicy cho phép), vì NGINX giới hạn 10 request/giây mỗi IP.
#   bash loadtest/autoscale_check.sh [RATE=40] [SECONDS_ON=100]
set -euo pipefail
rate=${1:-40} on=${2:-100}
k() { MSYS_NO_PATHCONV=1 kubectl --context k3d-edai "$@"; }
image=$(k -n mcp get deploy ml-mcp -o jsonpath='{.spec.template.spec.containers[0].image}')
hpa() { k -n mcp get hpa "keda-hpa-$1" -o jsonpath='{.status.currentMetrics[0].external.current.averageValue} {.status.currentReplicas}'; }
load='
import asyncio, random, sys, time
import httpx
rate, seconds = int(sys.argv[1]), int(sys.argv[2])
taken, failed = [], []
async def one(client):
    start = time.perf_counter()
    try:
        reply = await client.get(f"/v1/customers/{random.randint(1, 2000)}/purchase-propensity")
        ok = reply.status_code in (200, 404)
    except httpx.HTTPError as exc:
        ok, reply = False, exc
    taken.append(time.perf_counter() - start)
    if not ok: failed.append(repr(reply))
async def main():
    # keep-alive off: every request picks a pod again, so new pods get their share at once
    async with httpx.AsyncClient(base_url="http://ml-mcp.mcp.svc.cluster.local", timeout=10,
                                 limits=httpx.Limits(max_keepalive_connections=0)) as client:
        tasks, start = [], time.perf_counter()
        for i in range(rate * seconds):
            await asyncio.sleep(max(0, start + i / rate - time.perf_counter()))
            tasks.append(asyncio.create_task(one(client)))
        await asyncio.gather(*tasks)
        total = time.perf_counter() - start
    taken.sort()
    print(f"{len(taken)} request, {len(taken) / total:.1f} request/giây, lỗi {len(failed)}, p50 {taken[len(taken) // 2] * 1000:.0f} ms, p95 {taken[int(len(taken) * .95)] * 1000:.0f} ms", *set(failed[:3]))
asyncio.run(main())
'
pod=autoscale-load-$(date +%s)
k -n ingress run "$pod" --restart=Never --image="$image" --image-pull-policy=IfNotPresent --command -- python -c "$load" "$rate" "$on" >/dev/null
trap 'k -n ingress delete pod "$pod" --wait=false >/dev/null' EXIT
echo "tải: $rate request/giây vào ml-mcp trong $on giây"
echo "giây  ml-mcp req/s mỗi pod, số pod   drift-api req/s mỗi pod, số pod   (ngưỡng: 10 request/giây mỗi pod; m = phần nghìn)"
start=$SECONDS peak_ml=0 peak_drift=0
while ((SECONDS - start < on + 240)); do
  read -r ml_load ml_pods <<<"$(hpa ml-mcp)"
  read -r drift_load drift_pods <<<"$(hpa drift-api)"
  printf '%4d  %13s  %4s   %16s  %4s\n' $((SECONDS - start)) "$ml_load" "$ml_pods" "$drift_load" "$drift_pods"
  ((ml_pods > peak_ml)) && peak_ml=$ml_pods
  ((drift_pods > peak_drift)) && peak_drift=$drift_pods
  if ((SECONDS - start > on && ml_pods == 2 && drift_pods == 2)); then break; fi
  sleep 10
done
k -n ingress logs "$pod" | tail -3
echo "cao nhất: ml-mcp $peak_ml pod, drift-api $peak_drift pod; cuối cùng: ml-mcp $ml_pods, drift-api $drift_pods"
((peak_ml > 2 && peak_drift > 2 && ml_pods == 2 && drift_pods == 2))
