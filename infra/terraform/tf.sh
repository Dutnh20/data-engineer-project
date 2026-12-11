#!/usr/bin/env bash
# Dùng: ./tf.sh <thư mục> <plan|apply|destroy|output> [tham số terraform khác]
# Mỗi thư mục là một root module, state nằm trong bucket GCS chung với prefix = tên thư mục.
# Thứ tự dựng: bootstrap -> network -> registry iam storage budget -> gke vm -> dns
set -euo pipefail
cd "$(dirname "$0")"
module="$1"; shift
vars="$PWD/common.tfvars"
[ -f "$vars" ] || { echo "Thiếu $vars (chép từ common.tfvars.example)"; exit 1; }

if [ "$module" = "bootstrap" ]; then
  terraform -chdir=bootstrap init -input=false
else
  bucket=$(sed -n 's/^state_bucket *= *"\(.*\)".*/\1/p' "$vars")
  terraform -chdir="$module" init -input=false -reconfigure \
    -backend-config="bucket=$bucket" -backend-config="prefix=$module"
fi

cmd="$1"; shift
case "$cmd" in
  output) terraform -chdir="$module" output "$@" ;;
  *)      terraform -chdir="$module" "$cmd" -var-file="$vars" "$@" ;;
esac
