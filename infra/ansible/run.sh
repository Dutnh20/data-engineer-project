#!/usr/bin/env bash
# Dùng: infra/ansible/run.sh [tham số ansible-playbook]   ví dụ: EDAI_OPS_HOST=<ops_public_ip> infra/ansible/run.sh -i inventory/aws.yml playbooks/ops.yml
# Ansible không chạy trên Windows nên chạy trong Docker, giống infra/aws/tf.sh. Khoá SSH ~/.ssh/edai_aws (chỉ đọc) và thư mục
# secret ~/.edai/secrets (Vault init, mật khẩu Jenkins/Langfuse do role sinh ra) được mount vào container, không nằm trong repo.
set -euo pipefail
cd "$(dirname "$0")"
export MSYS_NO_PATHCONV=1 # Git Bash trên Windows: giữ nguyên đường dẫn trong tham số docker
host_path() { if command -v cygpath >/dev/null; then cygpath -w "$1"; else echo "$1"; fi; }
mkdir -p "$HOME/.edai/secrets" && chmod 700 "$HOME/.edai/secrets"
docker build -q -t edai/ansible:14.7.0 - >/dev/null <<'EOF'
FROM python:3.12-slim
RUN apt-get update && apt-get install -y --no-install-recommends openssh-client && rm -rf /var/lib/apt/lists/* \
 && pip install --no-cache-dir ansible==14.7.0
EOF
# Thư mục mount từ Windows có quyền 0777: Ansible bỏ qua ansible.cfg ở thư mục như vậy, và ssh từ chối khoá không phải 0600.
docker run --rm -i -v "$(host_path "$PWD"):/ansible:ro" -w /ansible -e ANSIBLE_CONFIG=/ansible/ansible.cfg \
  -v "$(host_path "$HOME/.ssh/edai_aws"):/key:ro" -e ANSIBLE_PRIVATE_KEY_FILE=/root/key \
  -v "$(host_path "$HOME/.edai/secrets"):/root/.edai/secrets" -e EDAI_OPS_HOST \
  --entrypoint sh edai/ansible:14.7.0 -c 'install -m 600 /key /root/key && exec ansible-playbook "$@"' sh "$@"
