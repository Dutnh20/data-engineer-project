#!/usr/bin/env bash
# Kiểm tra Web API kéo dữ liệu (ml-mcp) và drift-api sau NGINX: HTTPS, username/password, rate limit 10 request/giây mỗi IP
# (sheet final, F02, F41). In một dòng cho mỗi ca; thoát mã 1 nếu có ca sai. Mật khẩu đọc từ Vault, không in ra.
#   VAULT_INIT=~/.edai/vault-local-init.json bash loadtest/web_api_check.sh [https://api.edai.localhost]
set -euo pipefail
base=${1:-https://api.edai.localhost}
init=${VAULT_INIT:-$HOME/.edai/vault-local-init.json} ca=${EDAI_CA:-$HOME/.edai/edai-local-ca.crt}
password=$(python -c 'import json, sys; print(json.load(open(sys.argv[1]))["root_token"])' "$init" | tr -d '\r' |
  kubectl --context k3d-edai -n vault exec -i vault-0 -- sh -c \
    'read -r VAULT_TOKEN && export VAULT_TOKEN && vault kv get -field=password secret/edai/ingress')
failed=0
request() { # auth (none|wrong|ok), curl args...: status code; credentials go through stdin, not the command line
  local auth=$1 config=""
  shift
  case $auth in ok) config="user = \"admin:$password\"" ;; wrong) config='user = "admin:wrong"' ;; esac
  printf '%s\n' "$config" | curl -s -o /dev/null -w '%{http_code}' --cacert "$ca" --ssl-no-revoke -K - "$@"
}
expect() { # description, expected status, actual status
  if [[ $2 == "$3" ]]; then echo "đạt  $3  $1"; else echo "SAI  $3 (cần $2)  $1"; failed=1; fi
}
one=$base/v1/customers/7/purchase-propensity
expect "không đăng nhập" 401 "$(request none "$one")"
expect "sai mật khẩu" 401 "$(request wrong "$one")"
expect "đúng mật khẩu, khách 7" 200 "$(request ok "$one")"
expect "khách không tồn tại" 404 "$(request ok "$base/v1/customers/999999999/purchase-propensity")"
expect "mã khách không phải số" 422 "$(request ok "$base/v1/customers/abc/purchase-propensity")"
expect "drift trực tiếp, đúng mật khẩu" 200 "$(request ok "$base/v1/drift")"
expect "drift, không đăng nhập" 401 "$(request none "$base/v1/drift")"
expect "đường sự kiện /events không mở ra ngoài" 404 "$(request ok -X POST "$base/events")"
expect "/metrics không mở ra ngoài" 404 "$(request ok "$base/metrics")"
printf 'user = "admin:%s"\n' "$password" | curl -s --cacert "$ca" --ssl-no-revoke -K - "$one"; echo
sleep 3 # let the burst allowance refill
codes=$(printf 'user = "admin:%s"\n' "$password" |
  curl -s -Z --parallel-max 60 -o /dev/null -w '%{http_code}\n' --cacert "$ca" --ssl-no-revoke -K - "$one?n=[1-60]" | sort | uniq -c)
echo "60 request cùng lúc:" $codes
grep -q ' 429' <<<"$codes" && grep -q ' 200' <<<"$codes" || { echo "SAI  cần có cả 200 (trong hạn mức) và 429 (vượt hạn mức)"; failed=1; }
exit $failed
