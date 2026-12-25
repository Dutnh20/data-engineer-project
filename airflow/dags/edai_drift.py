"""Kiểm tra drift định kỳ trên offline store, và train lại khi có drift (sheet final, F49, F50).

check_drift : bản feature mới nhất trong offline store (qua Feast) và dự đoán của model production cho nó, so với phân phối
              trên tập test của chính model đó (PSI, ml/drift.py) -> PushGateway -> Grafana -> /data/drift/<ts>.json.
              Không cần nhãn: khách có mua hay không thì 7 ngày sau mới biết.
drifted     : dòng cuối của check_drift là "true" thì đi tiếp, "false" thì bỏ qua phần còn lại.
retrain     : gọi API của Kubeflow Pipelines, chạy pipeline huấn luyện trên chính bản feature đó. Model mới chỉ lên production
              khi qua cổng promotion.
"""
import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import ShortCircuitOperator
from airflow.providers.docker.operators.docker import DockerOperator

from edai_common import BASE_DAG, COMMON, S3_ENV, params, var

ML_IMAGE = "{{ var.value.get('edai_ml_image', 'edai/ml:dev') }}"
# MLflow, PushGateway và KFP nằm trong cluster: task nối vào mạng của cluster (infra/local/k8s/airflow-access.yaml).
CLUSTER = {**COMMON, "network_mode": os.environ.get("EDAI_CLUSTER_NETWORK", "k3d-edai")}


def cluster_url(name, port):
    """URL của một dịch vụ trong cluster: Variable `edai_<name>_url`, mặc định là NodePort của cluster local."""
    return "{{ var.value.get('edai_%s_url', 'http://k3d-edai-server-0:%d') }}" % (name, port)


with DAG(dag_id="edai_drift", description="Drift của offline store -> Grafana -> train lại", start_date=datetime(2026, 12, 1),
         tags=["final", "ml"], doc_md=__doc__, params=params("ml_feat_version"), **{**BASE_DAG, "schedule": "@daily"}) as dag:
    check = DockerOperator(
        task_id="check_drift", image=ML_IMAGE,
        command=["python", "-m", "ml.drift_job", "--feat-version", var("ml_feat_version"),
                 "--pushgateway", cluster_url("pushgateway", 30091), "--report", "/data/drift/{{ ts_nodash }}.json"],
        environment={**S3_ENV, "FEAST_S3_ENDPOINT": S3_ENV["S3_ENDPOINT_URL"], "MLFLOW_TRACKING_URI": cluster_url("mlflow", 30500)},
        execution_timeout=timedelta(minutes=15), **CLUSTER)
    drifted = ShortCircuitOperator(
        # XCom của DockerOperator là khối log cuối, có thể gồm nhiều dòng.
        task_id="drifted", python_callable=lambda output: output.strip().rsplit("\n", 1)[-1] == "true",
        op_kwargs={"output": "{{ ti.xcom_pull(task_ids='check_drift') }}"})
    retrain = DockerOperator(
        task_id="retrain", image=ML_IMAGE,
        command=["python", "-m", "ml.pipelines.purchase_propensity", "submit", "--host", cluster_url("kfp", 30888),
                 "--feat-version", var("ml_feat_version")],
        execution_timeout=timedelta(hours=1), **CLUSTER)
    check >> drifted >> retrain
