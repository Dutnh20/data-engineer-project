#!/usr/bin/env bash
# Dùng: ./tf.sh <thư mục> <plan|apply|destroy|output|validate> [tham số terraform khác]
# Terraform chạy trong Docker (máy không cần cài). Credential lấy từ profile AWS (mặc định `edai`) trong ~/.aws, mount chỉ đọc.
# Mỗi thư mục là một root module; state nằm trong bucket S3 chung, key = <thư mục>/terraform.tfstate, khoá bằng file .tflock trên S3.
# Thứ tự dựng: bootstrap -> budget -> network -> iam registry storage -> eks -> vm
# Gỡ sau khi chụp bằng chứng: vm -> eks -> storage registry iam -> network (giữ bootstrap và budget).
set -euo pipefail
cd "$(dirname "$0")"
module="$1"; cmd="$2"; shift 2
vars=common.tfvars
[ -f "$vars" ] || [ "$cmd" = validate ] || { echo "Thiếu infra/aws/$vars (chép từ common.tfvars.example)"; exit 1; }

export MSYS_NO_PATHCONV=1 # Git Bash trên Windows: giữ nguyên đường dẫn trong tham số docker
host_path() { if command -v cygpath >/dev/null; then cygpath -w "$1"; else echo "$1"; fi; }
# .terraform và cache provider nằm trong volume Docker: không rải ~700 MB provider vào từng thư mục của repo.
tf() {
  docker run --rm -i -v "$(host_path "$PWD"):/work" -w "/work/$module" \
    -v "$(host_path "$HOME/.aws"):/root/.aws:ro" -e AWS_PROFILE="${AWS_PROFILE:-edai}" \
    -v edai-tf-data:/tfdata -e TF_DATA_DIR="/tfdata/$module" -e TF_PLUGIN_CACHE_DIR=/tfdata/plugins \
    --entrypoint sh hashicorp/terraform:1.17 -c 'mkdir -p "$TF_PLUGIN_CACHE_DIR" && exec terraform "$@"' terraform "$@"
}

if [ "$cmd" = validate ]; then
  tf init -input=false -backend=false >/dev/null && tf validate "$@"
  exit
fi
if [ "$module" = bootstrap ]; then
  tf init -input=false
else
  bucket=$(sed -n 's/^state_bucket *= *"\(.*\)".*/\1/p' "$vars")
  region=$(sed -n 's/^region *= *"\(.*\)".*/\1/p' "$vars")
  tf init -input=false -reconfigure -backend-config="bucket=$bucket" \
    -backend-config="key=$module/terraform.tfstate" -backend-config="region=$region"
fi
case "$cmd" in
  plan|apply|destroy|import|refresh) tf "$cmd" -var-file=../common.tfvars "$@" ;;
  *) tf "$cmd" "$@" ;; # output, state, show...
esac
