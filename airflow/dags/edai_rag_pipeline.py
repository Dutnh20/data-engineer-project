"""RAG (EDAI-2 T18, R09): corpus trên rag-raw -> chunk -> embedding -> Feast (offline Parquet + online pgvector).

feast_apply   : đăng ký/cập nhật định nghĩa Feast rồi tạo chỗ ghi offline (init_offline.py); cả hai idempotent.
chunk         : kiểm _READY + SHA256 của corpus, làm sạch Markdown, chia cửa sổ 256 token / overlap 32.
embed         : multilingual-e5-small ("passage:", chuẩn hóa) -> s3://feast-offline/document_chunks/corpus_version=<v>/.
write_online  : ghi vào online store qua Feast; xóa chunk của lần chạy/version cũ.
validate      : số lượng, chiều vector, offline = online, golden questions trong top-5 -> /data/rag/<v>/rag_report.json.
emit_datahub  : lineage/schema/owner/assertion lên DataHub (T21, R10); chạy cả khi validate lỗi, Variable
                edai_datahub_gms trống thì bỏ qua. Task này fail theo validate nên trạng thái DAG vẫn đúng.
"""
import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator

from edai_common import BASE_DAG, COMMON, DATAHUB_ENV, FEAST_ENV, S3_ENV, params, var

# Image do Jenkins deploy (T53) nằm ở Variable edai_rag_image; không có thì dùng bản build tay. Không cho đặt qua Param của
# form Trigger: chọn image là chọn code sẽ chạy.
RAG_IMAGE = "{{ var.value.get('edai_rag_image', '%s') }}" % os.environ.get("EDAI_RAG_IMAGE", "edai/rag-tasks:dev")

with DAG(dag_id="edai_rag_pipeline", description="RAG: rag-raw -> chunk -> embedding -> Feast",
         start_date=datetime(2026, 12, 1), params=params("corpus_version"), tags=["edai2", "rag", "feast"],
         doc_md=__doc__, **BASE_DAG) as dag:
    version = var("corpus_version")
    env = {**S3_ENV, **FEAST_ENV, **DATAHUB_ENV}

    def task(task_id, command, entrypoint=None, minutes=30, **kwargs):
        return DockerOperator(task_id=task_id, image=RAG_IMAGE, entrypoint=entrypoint, command=command,
                              environment=env, execution_timeout=timedelta(minutes=minutes), **COMMON, **kwargs)

    # Lệnh dạng list: DockerOperator tách chuỗi theo khoảng trắng, sh -c cần cả câu lệnh là một tham số.
    apply = task("feast_apply", ["feast apply && python init_offline.py"], entrypoint=["sh", "-c"], minutes=10)
    steps = [task(name.replace("-", "_"), f"{name} --corpus-version {version}")
             for name in ("chunk", "embed", "write-online", "validate")]
    emit = task("emit_datahub", f"emit-datahub --corpus-version {version}", minutes=10, trigger_rule="all_done")
    apply >> steps[0] >> steps[1] >> steps[2] >> steps[3] >> emit
