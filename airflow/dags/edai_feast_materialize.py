"""Feast materialize tăng dần (EDAI-2 T19, R11): feat_customer_orders_90d (offline, Parquet DP3) -> online store, mỗi giờ.

feast_apply : trỏ nguồn customer_orders_90d vào bản DP3 đã công bố của Variable edai_feat_version.
materialize : lần đầu nạp cả lịch sử, các lần sau materialize_incremental (Feast giữ mốc end của lần trước);
              end = min(data_interval_end, snapshot mới nhất) -> /data/feast/materialize/<ts>.json.
Có snapshot mới hoặc bản sửa: chạy DP3 với feat_version mới rồi đổi Variable edai_feat_version; lần chạy sau thấy nguồn đổi
thì nạp lại cả lịch sử của bản đó.
"""
import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator

from edai_common import BASE_DAG, COMMON, FEAST_ENV, S3_ENV

# Cùng cách chọn image như edai_rag_pipeline. Jenkins (T53) đổi hai Variable cùng lúc: feast apply xóa khỏi registry mọi object
# không có trong repo của nó, nên hai DAG chạy hai bản definitions.py khác nhau sẽ xóa object của nhau.
FEAST_IMAGE = "{{ var.value.get('edai_feast_image', '%s') }}" % os.environ.get("EDAI_FEAST_IMAGE", "edai/feature-repo:dev")

with DAG(dag_id="edai_feast_materialize", description="Feast: offline -> online, tăng dần",
         start_date=datetime(2026, 12, 1), tags=["edai2", "feast"], doc_md=__doc__,
         **{**BASE_DAG, "schedule": "@hourly"}) as dag:
    env = {**S3_ENV, **FEAST_ENV}
    apply = DockerOperator(task_id="feast_apply", image=FEAST_IMAGE, command=["apply"], environment=env,
                           execution_timeout=timedelta(minutes=10), **COMMON)
    materialize = DockerOperator(
        task_id="materialize", image=FEAST_IMAGE, entrypoint=["python"],
        command=["materialize.py", "--end", "{{ data_interval_end.isoformat() }}",
                 "--report", "/data/feast/materialize/{{ ts_nodash }}.json"],
        environment=env, execution_timeout=timedelta(minutes=30), **COMMON)
    apply >> materialize
