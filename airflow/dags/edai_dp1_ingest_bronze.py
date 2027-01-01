"""DP1: kéo dữ liệu từ source-department (MinIO) về Bronze, rồi validate.

ingest_to_bronze : chép từng Parquet nguồn sang Bronze, kiểm SHA256/kích thước/schema/số dòng, ghi _SUCCESS.json.
validate_bronze  : đọc lại marker + report đã công bố; so verified_files với expected_files.
trigger_dp2      : khi validate xong (và run_next=true) kích hoạt DP2 với cùng bộ version.
"""
from datetime import datetime

from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator

from edai_common import (BASE_DAG, COMMON, GENERATOR_IMAGE, RUN_NEXT, batch_env, image, params,
                         trigger_next, validate_task, var)

CHAIN = ("bronze_version", "silver_version", "gold_version", "feat_version", "feat_window_days", "feat_snapshots",
         "feat_snapshot_step_days")

with DAG(dag_id="edai_dp1_ingest_bronze", description="DP1 nguồn -> Bronze", start_date=datetime(2026, 10, 1),
         params={**params("source_prefix", *CHAIN), **RUN_NEXT}, tags=["edai", "dp1", "bronze"],
         doc_md=__doc__, **BASE_DAG) as dag:
    bronze = var("bronze_version")
    ingest = DockerOperator(
        task_id="ingest_to_bronze", image=image("dp1", GENERATOR_IMAGE), entrypoint=["python"],
        command=(f"-m pipelines.dp1_source_to_bronze --source-prefix {var('source_prefix')}"
                 f" --dataset-version {bronze} --out /data/bronze/{bronze}"),
        environment=batch_env("bronze"), **COMMON)
    validate = validate_task(DockerOperator, "validate_bronze", "bronze", bronze)
    gate, trigger = trigger_next("trigger_dp2", "edai_dp2_bronze_to_gold", CHAIN)
    ingest >> validate >> gate
