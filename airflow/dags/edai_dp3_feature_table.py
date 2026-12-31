"""DP3: tính bảng offline feature feat_customer_orders_<N>d từ Gold, rồi validate.

build_features    : feat_customer_orders.py; cột event_timestamp + created, point-in-time correct.
validate_features : đọc lại marker/report; kiểm tra quality check, có event_timestamp và created.
"""
from datetime import datetime

from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator

from edai_common import BASE_DAG, RUN_NEXT, SPARK_IMAGE, image, params, spark_task, validate_task, var

IMAGE = image("dp3", SPARK_IMAGE)

with DAG(dag_id="edai_dp3_feature_table", description="DP3 Gold -> feat_ table", start_date=datetime(2026, 10, 1),
         # run_next được DP2 truyền sang; DP3 là DAG cuối nên không dùng tới.
         params={**params("gold_version", "feat_version", "feat_window_days", "feat_snapshots",
                          "feat_snapshot_step_days"), **RUN_NEXT},
         tags=["edai", "dp3", "feature"], doc_md=__doc__, **BASE_DAG) as dag:
    gold, feat = var("gold_version"), var("feat_version")
    window, snaps, step = var("feat_window_days"), var("feat_snapshots"), var("feat_snapshot_step_days")
    build = spark_task(DockerOperator, "build_features",
                       f"feat_customer_orders.py --gold-version {gold} --feat-version {feat} "
                       f"--window-days {window} --snapshots {snaps} --snapshot-step-days {step} "
                       f"--out /data/features/{feat}", batch_role="feat", image=IMAGE)
    validate = validate_task(DockerOperator, "validate_features", "feat", feat, extra=f"--window-days {window}", image=IMAGE)
    build >> validate
