#!/usr/bin/env bash
# T40 (R30): mutation test chỉ trên code đã đổi. Với mỗi project trong services/, lấy các module nguồn (không phải test)
# khác với merge-base của BASE, chạy mutmut chỉ cho các module đó trong image của service (Linux: mutmut 3 không chạy
# trên Windows), rồi tính điểm = killed / mutant đã kiểm. Điểm <= MIN ở bất kỳ project nào thì exit 1.
#   scripts/mutation_changed.sh [BASE=origin/main] [MIN=80]
# Cấu hình mutmut nằm ở [tool.mutmut] trong services/<svc>/pyproject.toml; phiên bản ghim trong extra "test".
set -euo pipefail
base=${1:-origin/main} min=${2:-80}
cd "$(dirname "$0")/.."
repo=$(pwd -W 2>/dev/null || pwd) # Windows path for docker -v under Git Bash
since=$(git merge-base "$base" HEAD)
declare -A image=([common]=edai/feature-mcp:dev [feature-mcp]=edai/feature-mcp:dev [rag-mcp]=edai/rag-mcp:dev
                  [ml-mcp]=edai/ml-mcp:dev [a2a-delegate]=edai/a2a-delegate:dev [drift-api]=edai/drift-api:dev)
declare -A package=([common]=edai_service [feature-mcp]=app [rag-mcp]=app [ml-mcp]=app [a2a-delegate]=app [drift-api]=app)

# Runs in the service image (sh is dash). $1 = MIN, the rest = mutant name globs. The service dir is copied, because
# mutmut writes mutants/ next to the sources.
in_container='
set -e
min=$1; shift
cp -r /svc /tmp/w && cd /tmp/w
pip install -q --user $(python -c "import tomllib; print(\" \".join(tomllib.load(open(\"pyproject.toml\", \"rb\"))[\"project\"][\"optional-dependencies\"][\"test\"]))") 2>/dev/null
export PATH=$HOME/.local/bin:$PATH PYTHONPATH=.:/app:/repo
mutmut run --max-children 8 "$@" > /tmp/mutmut.log 2>&1 || { tail -20 /tmp/mutmut.log; exit 1; }
mutmut results 2>/dev/null | sed "s/^/  /"
mutmut results --all true 2>/dev/null | python /tmp/score.py "$min" "$@"
'
score='
import fnmatch, sys
min_score, globs = float(sys.argv[1]), sys.argv[2:]
counts = {}
for line in sys.stdin:
    name, _, status = line.strip().rpartition(": ")
    if any(fnmatch.fnmatch(name, g) for g in globs):
        counts[status] = counts.get(status, 0) + 1
checked = sum(n for s, n in counts.items() if s not in ("not checked", "skipped"))
score = 100 * counts.get("killed", 0) / max(checked, 1)
print(f"  {counts} -> score {score:.1f}% (min {min_score:g}%)")
sys.exit(0 if checked and score > min_score else 1)
'
failed=0
for svc in common feature-mcp rag-mcp ml-mcp a2a-delegate drift-api; do
  pkg=${package[$svc]}
  # services/ml-mcp/app/main.py -> app.main.* (mutmut names mutants <module>.x_<function>__mutmut_<n>)
  globs=$(git diff --name-only "$since" -- "services/$svc/$pkg/" | grep -E '\.py$' | grep -v '__init__\.py$' |
    sed -E "s#^services/$svc/##; s#\.py\$##; s#/#.#g; s#\$#.*#" || true)
  if [[ -z $globs ]]; then echo "$svc: no changed source module"; continue; fi
  echo "$svc: mutating $(echo $globs)"
  # shellcheck disable=SC2086 # globs are separate arguments
  if ! printf '%s' "$score" | MSYS_NO_PATHCONV=1 docker run --rm -i --tmpfs /tmp:exec,mode=1777 -e HOME=/tmp -v "$repo/services/$svc:/svc:ro" \
      --entrypoint sh "${image[$svc]}" -c "cat > /tmp/score.py; $in_container" sh "$min" $globs; then
    failed=1
  fi
done
exit $failed
