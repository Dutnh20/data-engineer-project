#!/usr/bin/env bash
# T08 + T42 acceptance: HTTPS routes through NGINX (R37, R42, R43). Prints status codes only, never credentials.
# Env: EDAI_BASIC_AUTH ("user:password", Vault secret/edai/ingress), EDAI_API_KEY (Vault secret/edai/web-api-keys),
#      EDAI_CA (CA certificate, default ~/.edai/edai-local-ca.crt), EDAI_DOMAIN (default edai.localhost).
# Credentials reach curl through a config on stdin (-K -), so they are not on any command line.
set -euo pipefail
: "${EDAI_BASIC_AUTH:?}" "${EDAI_API_KEY:?}"
ca=${EDAI_CA:-$HOME/.edai/edai-local-ca.crt} domain=${EDAI_DOMAIN:-edai.localhost}
grafana=https://grafana.$domain api=https://api.$domain
# --ssl-no-revoke: Git Bash curl uses Schannel, which also asks for revocation data the local CA does not publish.
tls=(--cacert "$ca" --ssl-no-revoke)
code() { curl -sS "${tls[@]}" -o /dev/null -w '%{http_code}' "$@"; }
auth() { printf 'user = "%s"\n' "$EDAI_BASIC_AUTH"; }
key() { printf 'header = "X-API-Key: %s"\n' "${1:-$EDAI_API_KEY}"; }

for host in grafana api; do
  echo "certificate $host.$domain:"
  openssl s_client -connect 127.0.0.1:443 -servername "$host.$domain" -verify_return_error -CAfile "$ca" \
    </dev/null 2>/dev/null | openssl x509 -noout -subject -issuer -enddate -ext subjectAltName | sed 's/^/  /'
done
echo "no CA given (system trust only): $(curl -sS -o /dev/null "$grafana/" 2>&1 | head -1 | cut -c1-80 || true)"

echo "grafana without credentials: $(code "$grafana/")"
echo "grafana wrong password: $(printf 'user = "admin:wrong"\n' | code -K - "$grafana/")"
echo "grafana with credentials, /api/health: $(auth | code -K - "$grafana/api/health")"
# Rate limit ui-rate-limit: 20 r/s with a burst of 100 per client IP. 300 parallel requests should hit 429.
echo "grafana 300 parallel requests: $(auth | curl -sS "${tls[@]}" -K - --parallel --parallel-max 100 \
  -o /dev/null -w '%{http_code}\n' "$grafana/api/health?n=[1-300]" | sort | uniq -c | tr -s ' \n' ' ')"

echo "api without key: $(code "$api/v1/users/7/features")"
echo "api wrong key: $(key wrong | code -K - "$api/v1/users/7/features")"
echo "api with key, /v1/users/7/features: $(key | code -K - "$api/v1/users/7/features")"
echo "api with key, /v1/users/0/features (invalid id): $(key | code -K - "$api/v1/users/0/features")"
for path in /mcp /metrics /healthz /docs; do echo "api with key, $path (not exposed): $(key | code -K - "$api$path")"; done
