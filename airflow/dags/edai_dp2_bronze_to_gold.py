"""DP2: Bronze -> Silver -> Gold (Spark), mỗi zone có stage ingest và validate.

ingest_silver   : DP2 Spark, chuẩn hóa/khử trùng/SCD2, ghi stg_* và _SUCCESS.json.
validate_silver : marker/report/file Silver còn nguyên, đủ bảng, mọi quality check passed.
ingest_gold     : DP3 (star schema) Spark, dựng dim_/fact_/agg_ với quality gate FK và đối soát.
validate_gold   : tương tự cho tám bảng Gold.
trigger_dp3     : khi validate xong (và run_next=true) kích hoạt DAG feature với cùng bộ version.
"""
from datetime import datetime

from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator

from edai_common import BASE_DAG, RUN_NEXT, SPARK_IMAGE, image, params, spark_task, trigger_next, validate_task, var

IMAGE = image("dp2", SPARK_IMAGE)
CHAIN = ("gold_version", "feat_version", "feat_window_days", "feat_snapshots", "feat_snapshot_step_days")

with DAG(dag_id="edai_dp2_bronze_to_gold", description="DP2 Bronze -> Silver -> Gold", start_date=datetime(2026, 10, 1),
         params={**params("bronze_version", "silver_version", *CHAIN), **RUN_NEXT},
         tags=["edai", "dp2", "silver", "gold"], doc_md=__doc__, **BASE_DAG) as dag:
    bronze, silver, gold = var("bronze_version"), var("silver_version"), var("gold_version")
    ingest_silver = spark_task(DockerOperator, "ingest_silver",
                               f"dp2_bronze_to_silver.py --bronze-version {bronze} --silver-version {silver} --out /data/silver/{silver}", batch_role="silver", image=IMAGE)
    validate_silver = validate_task(DockerOperator, "validate_silver", "silver", silver, image=IMAGE)
    ingest_gold = spark_task(DockerOperator, "ingest_gold",
                             f"dp3_silver_to_gold.py --silver-version {silver} --gold-version {gold} --out /data/gold/{gold}", batch_role="gold", image=IMAGE)
    validate_gold = validate_task(DockerOperator, "validate_gold", "gold", gold, image=IMAGE)
    gate, trigger = trigger_next("trigger_dp3", "edai_dp3_feature_table", CHAIN)
    ingest_silver >> validate_silver >> ingest_gold >> validate_gold >> gate
