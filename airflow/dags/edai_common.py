"""Cấu hình dùng chung cho các DAG EDAI.

Mọi kết nối và biến nằm trong Airflow, không ghi cứng trong DAG:
- Connection `edai_minio`  : endpoint, access key, secret key của MinIO (nạp từ EDAI_MINIO_CONN lúc khởi động).
- Variables `edai_*`       : phiên bản dữ liệu, prefix nguồn, Kafka... (nạp từ EDAI_VARIABLES lúc khởi động, sửa được ở Admin > Variables).

Thứ tự ưu tiên của mỗi tham số: config lúc Trigger (đã kiểm tra theo Param) > Variable `edai_<tên>` > mặc định.
Các hàm dưới đây trả về chuỗi Jinja để Airflow dựng giá trị lúc chạy (không đọc DB lúc parse DAG).
Ba pipeline DP1 -> DP2 -> DP3 là ba DAG riêng; DAG trước kích hoạt DAG sau khi đã validate xong,
truyền đúng các giá trị đã dùng để cả chuỗi chạy trên cùng một bộ version.
"""
import os
from datetime import timedelta

from airflow.models.param import Param
from docker.types import Mount

GENERATOR_IMAGE = os.environ.get("EDAI_GENERATOR_IMAGE", "edai-synthetic-generator:1.1.0")
SPARK_IMAGE = os.environ.get("EDAI_SPARK_IMAGE", "edai-spark-lab:3.5.6")
NETWORK = os.environ.get("EDAI_DOCKER_NETWORK", "edai-synthetic_default")
# Đường dẫn THẬT trên máy chủ Docker (không phải trong container Airflow) để bind vào task container.
HOST_OUTPUT = os.environ.get("EDAI_HOST_OUTPUT_DIR")
if not HOST_OUTPUT:
    raise RuntimeError("Thiếu EDAI_HOST_OUTPUT_DIR (đặt HOST_OUTPUT_DIR khi chạy compose.airflow.yaml)")

SPARK_OPTS = "--master local[2] --driver-memory 1g"

VERSION = r"^[A-Za-z0-9_-]+$"
# Mặc định khi chưa có Variable. Đổi code DP2/DP3 thì phải dùng silver/gold/feat version mới.
DEFAULTS = {
    "source_prefix": "synthetic/smoke",
    "bronze_version": "smoke_v1",
    "silver_version": "smoke_v3",
    "gold_version": "gold_v5",
    "feat_version": "feat_v5",
    "ml_feat_version": "ml_feat_v1",  # bản feature nhiều mốc dùng để train và kiểm drift (feat_version là bản đang phục vụ online)
    "feat_window_days": "90",
    "feat_snapshots": "1",
    "feat_snapshot_step_days": "1",
    "stream_version": "stream_v2",  # topic Kafka được tạo lại (--fresh-topics) -> checkpoint mới
    "topic_prefix": "edai",
    "kafka_bootstrap": "kafka:9092",
    "corpus_version": "v1",  # corpus RAG trên s3://rag-raw/<version>/ (edai_generator rag-corpus)
}
# Ràng buộc giá trị lúc Trigger: giá trị đi thẳng vào dòng lệnh của task nên chỉ cho phép ký tự an toàn.
PATTERNS = {
    "source_prefix": r"^[A-Za-z0-9_-]+(/[A-Za-z0-9_-]+)*$",
    "bronze_version": VERSION,
    "silver_version": VERSION,
    "gold_version": VERSION,
    "feat_version": VERSION,
    "ml_feat_version": VERSION,
    "feat_window_days": r"^[1-9][0-9]{0,3}$",
    "feat_snapshots": r"^[1-9][0-9]{0,2}$",
    "feat_snapshot_step_days": r"^[1-9][0-9]?$",
    "stream_version": VERSION,
    "topic_prefix": r"^[A-Za-z0-9._-]+$",
    "kafka_bootstrap": r"^[A-Za-z0-9.-]+:[0-9]{1,5}(,[A-Za-z0-9.-]+:[0-9]{1,5})*$",
    "corpus_version": r"^[a-z0-9][a-z0-9._-]{0,62}$",
}


def params(*names):
    """Param cho form Trigger: để trống thì dùng Variable/mặc định, có giá trị thì phải đúng mẫu."""
    return {name: Param(None, type=["null", "string"], pattern=PATTERNS[name],
                        description=f"Để trống: Variable edai_{name} hoặc '{DEFAULTS[name]}'")
            for name in names}


def var(name):
    """Giá trị tham số lúc chạy: params (config Trigger) > Airflow Variable `edai_<name>` > mặc định."""
    return "{{ params.%s or var.value.get('edai_%s', '%s') }}" % (name, name, DEFAULTS[name])


def image(name, default):
    """Image của một pipeline: Variable `edai_<name>_image` do Jenkins đặt khi deploy, chưa có thì dùng `default`."""
    return "{{ var.value.get('edai_%s_image', '%s') }}" % (name, default)


# Credentials lấy từ Airflow Connection `edai_minio`, truyền vào container task.
# Airflow tự che AWS_SECRET_ACCESS_KEY (***) trong Rendered Template và log.
S3_ENV = {
    "S3_ENDPOINT_URL": "{{ conn.edai_minio.extra_dejson.endpoint_url }}",
    "AWS_ACCESS_KEY_ID": "{{ conn.edai_minio.login }}",
    "AWS_SECRET_ACCESS_KEY": "{{ conn.edai_minio.password }}",
    "AWS_EC2_METADATA_DISABLED": "true",
}


def batch_env(role):
    """Select a fixed per-stage connection. A missing scoped connection must fail rendering."""
    mode = os.environ.get("EDAI_BATCH_S3_MODE", "lab")
    if mode == "lab":
        return S3_ENV
    if mode != "scoped" or role not in {"bronze", "silver", "gold", "feat", "validator"}:
        raise ValueError("Invalid batch S3 mode or role")
    return {key: value.replace("conn.edai_minio.", f"conn.edai_minio_{role}.")
            for key, value in S3_ENV.items()}


COMMON = dict(
    docker_url="unix://var/run/docker.sock",
    network_mode=NETWORK,
    mounts=[Mount(source=HOST_OUTPUT, target="/data", type="bind")],
    mount_tmp_dir=False,
    auto_remove="force" if os.environ.get("EDAI_BATCH_S3_MODE") == "scoped" else "success",
    tty=False,
)

DEFAULT_ARGS = {"owner": "edai", "retries": 0}
BASE_DAG = dict(schedule=None, catchup=False, max_active_runs=1, default_args=DEFAULT_ARGS)


def spark_task(DockerOperator, task_id, script_args, timeout_hours=4, extra_env=None, spark_opts="", image=SPARK_IMAGE, batch_role=None):
    """Task chạy spark-submit (local mode) trong image Spark."""
    storage = batch_env(batch_role) if batch_role else S3_ENV
    opts = f"{SPARK_OPTS} {spark_opts}".strip()
    return DockerOperator(
        task_id=task_id, image=image, entrypoint=["/opt/spark/bin/spark-submit"],
        command=f"{opts} /opt/app/spark_jobs/{script_args}",
        environment={**storage, **(extra_env or {})}, execution_timeout=timedelta(hours=timeout_hours), **COMMON)


# DataHub: Variable `edai_datahub_gms` (ví dụ http://datahub-gms:8080). Để trống thì validate không gửi gì lên DataHub.
DATAHUB_ENV = {
    "DATAHUB_GMS_URL": "{{ var.value.get('edai_datahub_gms', '') }}",
    "EDAI_AIRFLOW_RUN_ID": "{{ run_id }}",
    "EDAI_AIRFLOW_BASE_URL": "{{ var.value.get('edai_airflow_base_url', 'http://localhost:8085') }}",
}


# Feast (EDAI-2): PostgreSQL của registry + online store lấy từ Connection `edai_feast_pg` (compose.feast.yaml),
# MinIO cho offline store lấy từ `edai_minio`. Postgres trong Compose không bật TLS.
# FEAST_FEAT_VERSION: mọi `feast apply` trỏ nguồn khách hàng vào bản DP3 của Variable edai_feat_version (không lấy
# Param: DAG nào apply cũng phải ra cùng một đường dẫn, nếu không registry đổi qua đổi lại giữa các DAG).
FEAST_ENV = {
    "FEAST_PG_HOST": "{{ conn.edai_feast_pg.host }}",
    "FEAST_PG_USER": "{{ conn.edai_feast_pg.login }}",
    "FEAST_PG_PASSWORD": "{{ conn.edai_feast_pg.password }}",
    "FEAST_PG_SSLMODE": "disable",
    "FEAST_S3_ENDPOINT": "{{ conn.edai_minio.extra_dejson.endpoint_url }}",
    "FEAST_FEAT_VERSION": "{{ var.value.get('edai_feat_version', '%s') }}" % DEFAULTS["feat_version"],
}


def validate_task(DockerOperator, task_id, zone, version_template, extra="", image=SPARK_IMAGE):
    """Task validate: kiểm tra marker/report/file đã công bố của zone, rồi đẩy metadata + assertions lên DataHub."""
    return DockerOperator(
        task_id=task_id, image=image, entrypoint=["python3", "-m", "spark_jobs.validate_zone"],
        command=f"--zone {zone} --version {version_template} --out /data/validation {extra}".strip(),
        environment={**batch_env("validator"), **DATAHUB_ENV}, execution_timeout=timedelta(minutes=10), **COMMON)


def trigger_next(task_id, dag_id, names):
    """Kích hoạt DAG kế tiếp với đúng các giá trị đã dùng; bỏ qua khi Trigger với run_next=false."""
    from airflow.operators.trigger_dagrun import TriggerDagRunOperator
    from airflow.operators.python import ShortCircuitOperator

    gate = ShortCircuitOperator(
        task_id=f"should_{task_id}",
        python_callable=lambda run_next: run_next == "true",
        op_kwargs={"run_next": "{{ params.run_next }}"},
        ignore_downstream_trigger_rules=True,
    )
    trigger = TriggerDagRunOperator(
        task_id=task_id, trigger_dag_id=dag_id,
        conf={name: var(name) for name in names} | {"run_next": "{{ params.run_next }}"},
        wait_for_completion=False, reset_dag_run=False,
    )
    gate >> trigger
    return gate, trigger


# Kiểu chuỗi (không phải boolean): conf truyền sang DAG sau được render thành chuỗi.
RUN_NEXT = {"run_next": Param("true", type="string", enum=["true", "false"],
                              description="Chạy DAG kế tiếp (DP1 -> DP2 -> DP3) sau khi validate thành công")}
