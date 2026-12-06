"""DP4: Kafka -> Silver streaming (Spark Structured Streaming), loại trùng và chịu event muộn.

Cần Kafka đang chạy và đã có dữ liệu (generator plan-stream + produce). Job tự đối soát với Kafka và
thoát mã 1 (task đỏ) nếu còn trùng event_id, mất event hợp lệ hoặc không có dữ liệu sạch.
Connector Kafka được tải từ Maven lúc chạy (--packages), nên container task cần Internet lần đầu.
"""
from datetime import datetime

from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator

from edai_common import BASE_DAG, params, spark_task, var

KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6"

with DAG(dag_id="edai_dp4_stream_kafka", description="DP4 Kafka -> Silver", start_date=datetime(2026, 10, 1),
         params=params("stream_version", "topic_prefix", "kafka_bootstrap"),
         tags=["edai", "dp4", "streaming"], doc_md=__doc__, **BASE_DAG) as dag:
    stream = var("stream_version")
    spark_task(DockerOperator, "stream_kafka_to_silver",
               f"dp4_stream_to_silver.py --stream-version {stream} --topic-prefix {var('topic_prefix')}"
               f" --bootstrap {var('kafka_bootstrap')} --out /data/stream/{stream}",
               timeout_hours=1,
               spark_opts=f"--packages {KAFKA_PACKAGE} --conf spark.jars.ivy=/tmp/.ivy2")
