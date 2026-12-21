#!/usr/bin/env bash
# Golden conversations of an agent (T45-T47): each question in loadtest/golden/<agent>.tsv opens a new session; the agent
# must call exactly the listed tools and its answer must match every regex (joined by " & ").
# Runs in the tools image: bash infra/local/cluster.sh golden <agent>. Exit 1 if a conversation fails.
set -euo pipefail
export LC_ALL=C.UTF-8
agent=$1
kubectl -n kagent wait "agent.api.kagent.dev/$agent" --for=condition=Ready --timeout=3m
kubectl -n kagent port-forward svc/kagent-controller 8083:8083 >/dev/null 2>&1 &
trap 'kill $!' EXIT
sleep 3

total=0 failed=0
while IFS=$'\t' read -r tools want question <&3; do
  [[ $tools == \#* ]] && continue
  total=$((total + 1)) start=$SECONDS
  session=$(kagent agent session create --agent "$agent" -o json | sed -n 's/.*"session":{"id":"\([^"]*\)".*/\1/p')
  task=$(kagent agent invoke --session "$session" --timeout 3m -o json --task "$question" 2>&1 || true)
  result=${task%%\"history\":*} # artifacts only: the history repeats the question
  # tool name; a delegation is <tool>:<agent>. `|| true`: no match (no tool, no text) is a FAIL, not an exit
  called=$(grep -oE '"args":\{[^}]*\}, ?"id":"[^"]*", ?"name":"[a-z0-9_]+"\}, ?"metadata":\{"kagent.dev/a2a/part-type":"function_call"' <<<"$result" |
    sed -E 's/.*"agent":"([a-z-]+)".*"name":"([a-z0-9_]+)".*/\2:\1/; s/.*"name":"([a-z0-9_]+)"\}.*/\1/' | sort -u | xargs || true)
  answer=$(grep -oE '"text":"([^"\\]|\\.)*"' <<<"$result" | tail -1 | sed 's/^"text":"//; s/"$//; s/\\n/ /g' || true)
  verdict=PASS
  [[ $called == "$tools" ]] || verdict=FAIL
  while read -r regex; do grep -qE -- "$regex" <<<"$answer" || verdict=FAIL; done <<<"${want// & /$'\n'}"
  [[ $verdict == PASS ]] || failed=$((failed + 1))
  printf '%s %3ds  %s\n     tools: %s\n     answer: %s\n' "$verdict" $((SECONDS - start)) "$question" "${called:-none}" "${answer:-${task:0:300}}"
done 3<"loadtest/golden/$agent.tsv"
echo "$agent: $((total - failed))/$total conversations passed"
((failed == 0))
