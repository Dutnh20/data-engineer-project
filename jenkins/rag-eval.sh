#!/usr/bin/env bash
# Cổng Ragas (T63, R56): chạy Job rag-eval với image $1, in kết quả, thoát mã 1 nếu cổng trượt.
# Chạy trong image công cụ (ci.tools trong jenkins/rag-pipeline.Jenkinsfile); cần `cluster.sh rag-eval` đã chạy một lần.
set -euo pipefail
k() { kubectl -n ci "$@"; }
k delete job rag-eval --ignore-not-found --wait
sed "s#image: rag-eval\$#image: $1#" infra/k8s/ci/rag-eval-job.yaml | k apply -f -
until status=$(k get job rag-eval -o jsonpath='{.status.succeeded}{.status.failed}') && [[ -n $status ]]; do sleep 10; done
k logs job/rag-eval --tail 200 || true # pod không chạy được (image, hết hạn) thì không có log
[[ $(k get job rag-eval -o jsonpath='{.status.succeeded}') == 1 ]]
