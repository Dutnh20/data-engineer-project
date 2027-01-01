#!/usr/bin/env bash
# Golden conversations of an agent (T45-T47): each question in loadtest/golden/<agent>.tsv opens a new session; the agent
# must call exactly the listed tools and its answer must match every regex (joined by " & "). {propensity <customer>} stands for
# the percentage ml-mcp gives now: a number written in the file would fail the agents' CI after every new model.
# Runs in the tools image: bash infra/local/cluster.sh golden <agent> [question set]. Exit 1 if a conversation fails.
set -euo pipefail
export LC_ALL=C.UTF-8
agent=$1 questions=${2:-$1} port=${PORT:-8083}
api=(--api-url "http://localhost:$port" --gateway-url "http://localhost:$port")
kubectl -n kagent wait "agent.api.kagent.dev/$agent" --for=condition=Ready --timeout=3m
kubectl -n kagent port-forward svc/kagent-controller "$port:8083" >/dev/null 2>&1 &
trap 'kill $!' EXIT
sleep 3

propensity() { # customer -> regex: the percentage with 1 decimal (cut or rounded) or with none
  for _ in 1 2 3; do # only the expected value: one 503 from a busy pod must not fail an agent that answers well
    kubectl -n mcp exec deploy/ml-mcp -- python -c '
import json, sys, urllib.request
url = f"http://localhost:8080/v1/customers/{sys.argv[1]}/purchase-propensity"
p = 100 * json.load(urllib.request.urlopen(url, timeout=10))["probability"]
one_decimal = "|".join(sorted({f"{int(p * 10) / 10:.1f}", f"{p:.1f}"})).replace(".", "[.,]")
print(f"(^|[^0-9])({one_decimal}|{p:.0f} ?%)")' "$1" && return
    sleep 5
  done
  return 1
}

total=0 failed=0 wrong_tools=0 wrong_answers=0
while IFS=$'\t' read -r tools want question <&3; do
  [[ $tools == \#* ]] && continue
  while [[ $want =~ \{propensity\ ([0-9]+)\} ]]; do
    regex=$(propensity "${BASH_REMATCH[1]}")
    want=${want/"${BASH_REMATCH[0]}"/"$regex"}
  done
  total=$((total + 1)) start=${EPOCHREALTIME/./}
  session=$(kagent agent session create "${api[@]}" --agent "$agent" -o json | sed -n 's/.*"session":{"id":"\([^"]*\)".*/\1/p')
  task=$(kagent agent invoke "${api[@]}" --session "$session" --timeout 3m -o json --task "$question" 2>&1 || true)
  result=${task%%\"history\":*} # artifacts only: the history repeats the question
  # tool name; a delegation is <tool>:<agent>. `|| true`: no match (no tool, no text) is a FAIL, not an exit
  called=$(grep -oE '"args":\{[^}]*\}, ?"id":"[^"]*", ?"name":"[a-z0-9_]+"\}, ?"metadata":\{"kagent.dev/a2a/part-type":"function_call"' <<<"$result" |
    sed -E 's/.*"agent":"([a-z-]+)".*"name":"([a-z0-9_]+)".*/\2:\1/; s/.*"name":"([a-z0-9_]+)"\}.*/\1/' | sort -u | xargs || true)
  answer=$(grep -oE '"text":"([^"\\]|\\.)*"' <<<"$result" | tail -1 | sed 's/^"text":"//; s/"$//; s/\\n/ /g' || true)
  verdict=PASS answered=yes
  [[ $called == "$tools" ]] || { verdict=FAIL wrong_tools=$((wrong_tools + 1)); }
  while read -r regex; do grep -qE -- "$regex" <<<"$answer" || answered=no; done <<<"${want// & /$'\n'}"
  [[ $answered == yes ]] || { verdict=FAIL wrong_answers=$((wrong_answers + 1)); }
  [[ $verdict == PASS ]] || failed=$((failed + 1))
  ms=$(((${EPOCHREALTIME/./} - start) / 1000))
  printf '%s %5d ms  %s\n     tools: %s\n     answer: %s\n' "$verdict" "$ms" "$question" "${called:-none}" "${answer:-${task:0:300}}"
done 3<"loadtest/golden/$questions.tsv"
echo "$agent: $((total - failed))/$total conversations passed (wrong tools $wrong_tools, wrong answers $wrong_answers)"
((failed == 0))
