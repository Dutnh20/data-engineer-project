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
# Two streamed calls (agents stream) with the same long system prompt: TTFT is only measured on streams, and the second
# call should hit vLLM's prefix cache (blocks of 16 tokens; "hi" alone is too short to be cached).
system=$(for i in 1 2 3 4 5 6 7 8; do printf 'Bạn là trợ lý dữ liệu của cửa hàng, luôn trả lời ngắn gọn bằng tiếng Việt. '; done)
for i in 1 2; do
  printf '%s: ' "stream #$i (system prompt chung)"
  curl -sS -N -o /tmp/stream -w 'HTTP %{http_code}, byte đầu sau %{time_starttransfer} s, xong sau %{time_total} s\n' "$url" \
    -H 'Content-Type: application/json' -H "Authorization: Bearer $key" \
    -d "{\"model\":\"edai-chat\",\"stream\":true,\"max_tokens\":16,\"temperature\":0,\"messages\":[{\"role\":\"system\",\"content\":\"$system\"},{\"role\":\"user\",\"content\":\"Thủ đô của Việt Nam?\"}]}"
  printf '  %s chunk SSE, kết thúc: %s\n' "$(grep -c '^data: {' /tmp/stream)" "$(tail -c 200 /tmp/stream | grep -o 'data: \[DONE\]' || echo 'không thấy [DONE]')"
done
printf '%s: ' "1500 request trong 1 phút"
curl -sS -Z --parallel-max 32 -o /dev/null -w '%{http_code}\n' "$url?n=[1-1500]" -H 'Content-Type: application/json' \
  -H "Authorization: Bearer $key" -d '{"model":"edai-chat","max_tokens":1,"messages":[{"role":"user","content":"hi"}]}' |
  sort | uniq -c | tr '\n' ' '; echo
