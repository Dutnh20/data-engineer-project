# Runs inside the curl pod of llm_gateway_check.sh (sh, not bash). CLIENT = JSON of the bench client from Secret llm-api-keys.
key=$(echo "$CLIENT" | sed 's/.*"key":"\([^"]*\)".*/\1/')
url=http://agentgateway-proxy.agentgateway-system.svc.cluster.local/v1/chat/completions
ask() { # name, authorization header, prompt
  printf '%s: ' "$1" # %-Ns counts bytes, so Vietnamese labels would not line up
  curl -sS -o /tmp/out -w 'HTTP %{http_code}, %{time_total} s  ' "$url" -H 'Content-Type: application/json' ${2:+-H "Authorization: $2"} \
    -d "{\"model\":\"edai-chat\",\"max_tokens\":24,\"temperature\":0,\"messages\":[{\"role\":\"user\",\"content\":\"$3\"}]}"
  head -c 160 /tmp/out | sed 's/"id":"[^"]*",//'; echo
}
ask "có key" "Bearer $key" "Trả lời ngắn: thủ đô của Việt Nam là gì?"
ask "không có key" "" "Trả lời ngắn: thủ đô của Việt Nam là gì?"
ask "key sai" "Bearer not-a-key" "Trả lời ngắn: thủ đô của Việt Nam là gì?"
ask "PII: email" "Bearer $key" "Gửi hóa đơn tới nguyen.van.a@example.com"
ask "PII: số điện thoại VN" "Bearer $key" "Gọi cho tôi số 0912345678"
ask "số tiền VND (không phải PII)" "Bearer $key" "Tổng chi tiêu 871952000 VND, trung bình 45892210 VND mỗi đơn. Trả lời: ok"
printf '%s: ' "1500 request trong 1 phút"
curl -sS -Z --parallel-max 32 -o /dev/null -w '%{http_code}\n' "$url?n=[1-1500]" -H 'Content-Type: application/json' \
  -H "Authorization: Bearer $key" -d '{"model":"edai-chat","max_tokens":1,"messages":[{"role":"user","content":"hi"}]}' |
  sort | uniq -c | tr '\n' ' '; echo
