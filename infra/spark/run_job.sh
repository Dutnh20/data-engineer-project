#!/usr/bin/env bash
# Submit một Spark job lên cluster standalone (client mode) từ container spark-job.
#
# Cách dùng:
#   run_job.sh [đường_dẫn_job.py] [tham số của job...]
# Nếu tham số đầu không phải file .py, chạy DP2 Bronze -> Silver (giữ tương thích lệnh cũ).
# Ví dụ:
#   run_job.sh --bronze-version smoke_v1 --silver-version smoke_v1
#   run_job.sh /opt/app/spark_jobs/dp3_silver_to_gold.py --silver-version smoke_v1 --gold-version gold_v1
# Driver container phải dùng tên edai-silver-job (hoặc đặt SPARK_DRIVER_HOST trùng tên container).
set -euo pipefail

job="/opt/app/spark_jobs/dp2_bronze_to_silver.py"
if [[ $# -gt 0 && "$1" == *.py ]]; then
  job="$1"
  shift
  # Cho phép gọi ngắn gọn: dp3_silver_to_gold.py -> /opt/app/spark_jobs/dp3_silver_to_gold.py
  if [[ "$job" != /* ]]; then
    job="/opt/app/spark_jobs/$job"
  fi
fi
if [[ ! -f "$job" ]]; then
  echo "Không tìm thấy Spark job: $job" >&2
  exit 2
fi

exec /opt/spark/bin/spark-submit \
  --master "${SPARK_MASTER_URL:-spark://spark-master:7077}" \
  --deploy-mode client \
  --driver-memory "${SPARK_DRIVER_MEMORY:-1g}" \
  --executor-memory "${SPARK_EXECUTOR_MEMORY:-1g}" \
  --executor-cores "${SPARK_EXECUTOR_CORES:-2}" \
  --total-executor-cores "${SPARK_TOTAL_EXECUTOR_CORES:-2}" \
  --conf "spark.driver.host=${SPARK_DRIVER_HOST:-edai-silver-job}" \
  --conf spark.driver.bindAddress=0.0.0.0 \
  --conf spark.driver.port=37071 \
  --conf spark.blockManager.port=37072 \
  "$job" "$@"
