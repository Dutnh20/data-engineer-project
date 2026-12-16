#!/usr/bin/env bash
# Chạy thử repo Feast trên máy local: PostgreSQL + pgvector tạm (container, mật khẩu dùng một lần) và MinIO của
# stack compose. Dùng: bash feature_repo/check_local.sh   (cần `docker compose up -d minio`; .env có MINIO_ROOT_*)
set -euo pipefail
cd "$(dirname "$0")"
export MSYS_NO_PATHCONV=1 # Git Bash trên Windows: giữ nguyên đường dẫn trong tham số docker
host_path() { if command -v cygpath >/dev/null; then cygpath -w "$1"; else echo "$1"; fi; }
net=edai-synthetic_default
pw=$(openssl rand -hex 16)

docker build -q -t edai/feature-repo:dev . >/dev/null
docker run -d --rm --name edai-feast-pg --network "$net" -e POSTGRES_PASSWORD="$pw" -e POSTGRES_DB=feast \
  -v "$(host_path "$PWD/pg_init.sql"):/docker-entrypoint-initdb.d/pg_init.sql:ro" pgvector/pgvector:pg17 >/dev/null
trap 'docker rm -f edai-feast-pg >/dev/null' EXIT
# Kiểm qua TCP: lúc initdb, server tạm chỉ nghe unix socket rồi khởi động lại.
until docker exec edai-feast-pg pg_isready -h 127.0.0.1 -U postgres -d feast >/dev/null 2>&1; do sleep 1; done

docker run --rm --network "$net" --env-file ../.env \
  -e FEAST_PG_HOST=edai-feast-pg -e FEAST_PG_USER=postgres -e FEAST_PG_PASSWORD="$pw" -e FEAST_PG_SSLMODE=disable -e PYTHONPATH=/repo \
  -e FEAST_OFFLINE_BUCKET=feast-check `# dữ liệu thử (vector ngẫu nhiên, dòng push) không lẫn vào bucket thật` \
  -v "$(host_path "$PWD/tests"):/repo/tests:ro" --entrypoint sh edai/feature-repo:dev -c '
    set -e
    export AWS_ACCESS_KEY_ID="$MINIO_ROOT_USER" AWS_SECRET_ACCESS_KEY="$MINIO_ROOT_PASSWORD"
    pip install -q --user --disable-pip-version-check pytest >/dev/null
    python -m pytest -q -p no:cacheprovider tests/test_definitions.py
    feast apply
    echo "== feast plan (sau apply phải không còn thay đổi)"; feast plan
    python init_offline.py
    python tests/integration_check.py'
