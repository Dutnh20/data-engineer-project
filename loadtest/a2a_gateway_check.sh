#!/usr/bin/env bash
# A2A gateway check (T47, R24): only the coordinator's key reaches an agent through /a2a/<agent>, the specialists cannot
# call each other, and nobody but the gateway and the kagent UI reaches the controller's unauthenticated A2A endpoint.
# Reads agent cards only, so it needs no LLM. Runs in the tools image: bash infra/local/cluster.sh a2a-check.
# Exit 1 if a case fails.
set -euo pipefail
image=$(kubectl -n mcp get deploy a2a-delegate -o jsonpath='{.spec.template.spec.containers[0].image}')

probe() { # namespace, extra JSON for the pod spec, extra JSON for the container; python on stdin
  kubectl -n "$1" run "a2a-check-$RANDOM" --rm -i --quiet --restart=Never --image="$image" --overrides="{\"spec\":{
    \"automountServiceAccountToken\":false,\"terminationGracePeriodSeconds\":0$2,\"containers\":[{\"name\":\"probe\",
    \"image\":\"$image\",\"stdin\":true,\"stdinOnce\":true,\"command\":[\"python\",\"-\"]$3}]}}"
}

probe mcp ',"volumes":[{"name":"keys","secret":{"secretName":"mcp-agent-keys"}}]' \
  ',"volumeMounts":[{"name":"keys","mountPath":"/keys","readOnly":true}]' <<'PY' &
import json, pathlib, sys
import httpx
keys = {p.name: json.loads(p.read_text())["key"] for p in pathlib.Path("/keys").glob("*-*")} | {
    "coordinator": json.loads(pathlib.Path("/keys/coordinator").read_text())["key"], "wrong-key": "not-a-key", "no-key": None}
failed = 0
for caller, agent, want in [
    ("no-key", "data-agent", 401), ("wrong-key", "data-agent", 401),
    ("ml-rag-agent", "data-agent", 403), ("data-agent", "ml-rag-agent", 403),
    ("coordinator", "data-agent", 200), ("coordinator", "ml-rag-agent", 200), ("coordinator", "spike-assistant", 404),
]:
    headers = {"A2A-Version": "1.0"} | ({"Authorization": f"Bearer {keys[caller]}"} if keys[caller] else {})
    r = httpx.get(f"http://agentgateway-mcp.agentgateway-system.svc.cluster.local/a2a/{agent}/.well-known/agent-card.json",
                  headers=headers, timeout=10)
    name = r.json()["name"] if r.status_code == 200 else ""
    ok = r.status_code == want and (want != 200 or name == agent.replace("-", "_"))
    failed += not ok
    print("PASS" if ok else "FAIL", f"{caller} -> /a2a/{agent}: {r.status_code} {name}", flush=True)
sys.exit(bool(failed))
PY
gateway=$!

direct() { # namespace
  probe "$1" "" "" <<'PY' | sed "s/^\(....\)/\1 pod in $1/"
import sys
import httpx
try:
    r = httpx.get("http://kagent-controller.kagent.svc.cluster.local:8083/agents/kagent/data-agent/.well-known/agent-card.json",
                  timeout=4)
    print(f"FAIL -> kagent-controller:8083: reached ({r.status_code})")
except httpx.TransportError as exc:
    print(f"PASS -> kagent-controller:8083: blocked ({type(exc).__name__})")
PY
}
direct mcp > /tmp/direct-mcp &
direct kagent > /tmp/direct-kagent &
status=0
wait $gateway || status=1
wait
cat /tmp/direct-mcp /tmp/direct-kagent
[[ $(cat /tmp/direct-mcp /tmp/direct-kagent | grep -c "^PASS") == 2 ]] || status=1
exit $status
