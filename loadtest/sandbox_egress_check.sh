#!/usr/bin/env bash
# T44 acceptance (R20): a kagent sandbox (Agent Substrate, gVisor) reaches only the origins its EgressPolicy grants.
# Runs in the tools image (kagent CLI + kubectl): bash infra/local/cluster.sh sandbox-check. Exit 1 if a check fails.
set -euo pipefail
kubectl apply -f infra/k8s/agents/sandbox-egress-probe.yaml
kubectl -n kagent wait sandboxtemplate/r20-egress-probe --for=condition=Ready --timeout=5m
kubectl -n kagent port-forward svc/kagent-controller 8083:8083 >/dev/null 2>&1 &
pf=$!
sleep 3
id=$(kagent sandbox create r20-egress-probe --request-id "r20-$(date +%s)" --ttl 10m -o json |
  sed -n 's/.*"id":"\([^"]*\)".*/\1/p')
trap 'kagent sandbox delete "$id" >/dev/null; kill $pf' EXIT
api=$(kubectl get svc kubernetes -o jsonpath='{.spec.clusterIP}')

failed=0
check() { # description, expected text in the output, command run inside the sandbox
  local name=$1 want=$2 got
  shift 2
  got=$(kagent sandbox exec "$id" -- "$@" 2>&1 || true)
  if grep -qF -- "$want" <<<"$got"; then echo "PASS $name"; else echo "FAIL $name: ${got:0:200}"; failed=1; fi
}
check "granted origin https://pypi.org answers" "http 200" \
  curl -sS -I -o /dev/null -m 10 -w "http %{http_code}" https://pypi.org/simple/requests/
check "host outside the allow-list does not resolve" "Could not resolve host" curl -sS -m 10 https://files.pythonhosted.org/
check "in-cluster service does not resolve" "Could not resolve host" \
  curl -sS -m 10 http://feature-mcp.mcp.svc.cluster.local/healthz
check "plain HTTP to a public IP is denied by the egress proxy" "actor egress policy denied" curl -sS -m 10 http://1.1.1.1/
check "Kubernetes API ClusterIP is denied" "actor egress policy denied" curl -sS -m 10 "http://$api:443/"
check "TLS to a public IP is cut at the handshake" "TLS connect error" curl -sS -m 10 -k https://1.1.1.1/
check "cloud metadata address is unreachable" "Failed to connect" curl -sS -m 5 http://169.254.169.254/
check "sandbox kernel is gVisor" "gVisor" dmesg
exit $failed
