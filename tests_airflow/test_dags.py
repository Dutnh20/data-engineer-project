"""Kiểm tra DAG EDAI: import, thứ tự task, Param, lệnh render và conf của chuỗi DP1 -> DP2 -> DP3.

Chạy trong container Airflow (image không có pytest nên chạy trực tiếp cũng được):
    docker cp tests_airflow/test_dags.py edai-synthetic-airflow-1:/tmp/test_dags.py
    docker exec edai-synthetic-airflow-1 python /tmp/test_dags.py
Biến DAGS_DIR trỏ tới thư mục DAG (mặc định /opt/airflow/dags).
"""
import copy
import os
import sys

os.environ.setdefault("EDAI_HOST_OUTPUT_DIR", "/tmp/edai-output")

from airflow.models import DagBag  # noqa: E402
from jinja2 import Environment, StrictUndefined  # noqa: E402

DAGS_DIR = os.environ.get("DAGS_DIR", "/opt/airflow/dags")
_BAG = None


def bag():
    global _BAG
    if _BAG is None:
        _BAG = DagBag(DAGS_DIR, include_examples=False)
    return _BAG


class _Vars:
    def __init__(self, values):
        self.values = values

    def get(self, key, default=None):
        return self.values.get(key, default)


def render(template, params=None, variables=None):
    """Render như Airflow: params từ config Trigger, var.value từ Variables."""
    var = type("Var", (), {"value": _Vars(variables or {})})()
    return Environment(undefined=StrictUndefined).from_string(template).render(params=_Params(params or {}), var=var)


class _Params(dict):
    """Như params của Airflow: tham số không có trong config mang giá trị mặc định của Param (None, run_next="true")."""

    def __getattr__(self, name):
        return self.get(name, "true" if name == "run_next" else None)


def validate(dag, values):
    p = copy.deepcopy(dag.params)
    p.update(values)
    p.validate()


def test_no_import_errors():
    assert not bag().import_errors, bag().import_errors
    assert {"edai_dp1_ingest_bronze", "edai_dp2_bronze_to_gold", "edai_dp3_feature_table",
            "edai_dp4_stream_kafka", "edai_rag_pipeline", "edai_feast_materialize", "edai_drift"} <= set(bag().dag_ids)


def _chain(dag):
    order, task = [], next(t for t in dag.tasks if not t.upstream_task_ids)
    while task is not None:
        order.append(task.task_id)
        down = list(task.downstream_list)
        assert len(down) <= 1, task.task_id
        task = down[0] if down else None
    assert len(order) == len(dag.tasks)
    return order


def test_task_order():
    assert _chain(bag().get_dag("edai_dp1_ingest_bronze")) == [
        "ingest_to_bronze", "validate_bronze", "should_trigger_dp2", "trigger_dp2"]
    assert _chain(bag().get_dag("edai_dp2_bronze_to_gold")) == [
        "ingest_silver", "validate_silver", "ingest_gold", "validate_gold", "should_trigger_dp3", "trigger_dp3"]
    assert _chain(bag().get_dag("edai_dp3_feature_table")) == ["build_features", "validate_features"]
    assert _chain(bag().get_dag("edai_rag_pipeline")) == [
        "feast_apply", "chunk", "embed", "write_online", "validate", "emit_datahub"]
    assert _chain(bag().get_dag("edai_feast_materialize")) == ["feast_apply", "materialize"]
    assert _chain(bag().get_dag("edai_drift")) == ["check_drift", "drifted", "retrain"]

    scheduled = {"edai_feast_materialize": "@hourly", "edai_drift": "@daily"}  # các DAG khác chỉ chạy khi Trigger
    for dag_id in bag().dag_ids:
        dag = bag().get_dag(dag_id)
        assert dag.schedule_interval == scheduled.get(dag_id) and not dag.catchup and dag.max_active_runs == 1


def test_drift_checks_and_retrains_on_the_same_feature_version():
    dag = bag().get_dag("edai_drift")
    for task_id in ("check_drift", "retrain"):
        command = dag.get_task(task_id).command
        template = command[command.index("--feat-version") + 1]
        assert render(template) == "ml_feat_v1"
        assert render(template, {"ml_feat_version": "ml_drift_feat_v1"}) == "ml_drift_feat_v1"
    gate = dag.get_task("drifted").python_callable
    assert gate("true") and gate("true\n") and not gate("false") and not gate("None")
    # DockerOperator trả về khối log cuối, có thể gồm nhiều dòng
    assert gate('{"drifted": true}\ntrue') and not gate('{"drifted": true}\nfalse')


def test_each_data_pipeline_has_its_own_image_variable():
    """Jenkins (jobs dp1, dp2, dp3) deploys one pipeline by changing its Variable; the other two keep their image."""
    tasks = {"edai_dp1_ingest_bronze": ("edai_dp1_image", ["ingest_to_bronze"]),
             "edai_dp2_bronze_to_gold": ("edai_dp2_image", ["ingest_silver", "validate_silver", "ingest_gold", "validate_gold"]),
             "edai_dp3_feature_table": ("edai_dp3_image", ["build_features", "validate_features"])}
    for dag_id, (variable, task_ids) in tasks.items():
        for task_id in task_ids:
            template = bag().get_dag(dag_id).get_task(task_id).image
            assert render(template, variables={variable: "registry/x:1"}) == "registry/x:1", task_id
            assert render(template).startswith("edai-"), task_id  # no Variable: the image of compose.airflow.yaml


def test_triggers_point_to_next_dag():
    assert bag().get_dag("edai_dp1_ingest_bronze").get_task("trigger_dp2").trigger_dag_id == "edai_dp2_bronze_to_gold"
    assert bag().get_dag("edai_dp2_bronze_to_gold").get_task("trigger_dp3").trigger_dag_id == "edai_dp3_feature_table"


def test_params_reject_unsafe_values():
    dag = bag().get_dag("edai_dp1_ingest_bronze")
    validate(dag, {})
    validate(dag, {"bronze_version": "smoke_v9", "source_prefix": "synthetic/x", "run_next": "false"})
    for bad in [{"bronze_version": "a b"}, {"bronze_version": "x;rm -rf /"}, {"gold_version": "$(id)"},
                {"source_prefix": "../x"}, {"source_prefix": "/abs"}, {"feat_window_days": "0"},
                {"feat_snapshots": "-1"}, {"run_next": "True"}]:
        try:
            validate(dag, bad)
        except Exception:
            continue
        raise AssertionError(f"Param chấp nhận giá trị sai: {bad}")


def test_command_render_priority():
    task = bag().get_dag("edai_dp1_ingest_bronze").get_task("ingest_to_bronze")
    assert render(task.command) == ("-m pipelines.dp1_source_to_bronze --source-prefix synthetic/smoke"
                                    " --dataset-version smoke_v1 --out /data/bronze/smoke_v1")
    from_var = render(task.command, None, {"edai_bronze_version": "b_var"})
    assert "--dataset-version b_var --out /data/bronze/b_var" in from_var
    from_conf = render(task.command, {"bronze_version": "b_conf", "source_prefix": None},
                       {"edai_bronze_version": "b_var"})
    assert "--dataset-version b_conf --out /data/bronze/b_conf" in from_conf


def test_spark_commands_use_same_versions():
    dp2 = bag().get_dag("edai_dp2_bronze_to_gold")
    gold = render(dp2.get_task("ingest_gold").command)
    assert "dp3_silver_to_gold.py --silver-version smoke_v3 --gold-version gold_v5 --out /data/gold/gold_v5" in gold
    assert render(dp2.get_task("validate_gold").command) == "--zone gold --version gold_v5 --out /data/validation"
    dp3 = bag().get_dag("edai_dp3_feature_table")
    feat = render(dp3.get_task("build_features").command, {"gold_version": "g9"})
    assert "--gold-version g9 --feat-version feat_v5 --window-days 90 --snapshots 1 --snapshot-step-days 1" in feat
    weekly = render(dp3.get_task("build_features").command, {"feat_snapshots": "36", "feat_snapshot_step_days": "7"})
    assert "--snapshots 36 --snapshot-step-days 7" in weekly
    validate(dp3, {"feat_snapshot_step_days": "7"})
    assert render(dp3.get_task("validate_features").command).endswith("--window-days 90")


def test_trigger_conf_carries_versions():
    trigger = bag().get_dag("edai_dp1_ingest_bronze").get_task("trigger_dp2")
    conf = {k: render(v, {"gold_version": "g7", "feat_snapshot_step_days": "7", "run_next": "false"},
                      {"edai_feat_version": "f_var"})
            for k, v in trigger.conf.items()}
    assert conf == {"bronze_version": "smoke_v1", "silver_version": "smoke_v3", "gold_version": "g7",
                    "feat_version": "f_var", "feat_window_days": "90", "feat_snapshots": "1",
                    "feat_snapshot_step_days": "7", "run_next": "false"}
    # DAG nhận phải chấp nhận đúng conf này.
    validate(bag().get_dag("edai_dp2_bronze_to_gold"), conf)
    # DP2 chuyển tiếp nguyên cấu hình snapshot, nếu không DP3 dựng snapshot hằng ngày thay vì hằng tuần.
    trigger = bag().get_dag("edai_dp2_bronze_to_gold").get_task("trigger_dp3")
    assert render(trigger.conf["feat_snapshot_step_days"], conf) == "7"


def test_gate_follows_run_next():
    gate = bag().get_dag("edai_dp2_bronze_to_gold").get_task("should_trigger_dp3")
    assert gate.python_callable(run_next="true") is True
    assert gate.python_callable(run_next="false") is False


def test_rag_commands_and_params():
    dag = bag().get_dag("edai_rag_pipeline")
    assert render(dag.get_task("embed").command) == "embed --corpus-version v1"
    assert render(dag.get_task("write_online").command, None, {"edai_corpus_version": "v3"}) == (
        "write-online --corpus-version v3")
    assert render(dag.get_task("validate").command, {"corpus_version": "v2"}) == "validate --corpus-version v2"
    emit = dag.get_task("emit_datahub")
    # Chạy cả khi validate lỗi để assertion FAILURE lên DataHub; tự fail theo report nên DAG không xanh nhầm.
    assert emit.trigger_rule == "all_done" and render(emit.command) == "emit-datahub --corpus-version v1"
    assert render(emit.environment["DATAHUB_GMS_URL"], None, {"edai_datahub_gms": "http://gms:8080"}) == "http://gms:8080"
    apply = dag.get_task("feast_apply")
    assert apply.entrypoint == ["sh", "-c"] and apply.command == ["feast apply && python init_offline.py"]
    # Image do Jenkins deploy qua Variable edai_rag_image (T53), mọi task cùng một bản.
    ref = "localhost:5000/edai/rag-tasks:abc"
    assert {render(t.image) for t in dag.tasks} == {"edai/rag-tasks:dev"}
    assert {render(t.image, None, {"edai_rag_image": ref}) for t in dag.tasks} == {ref}
    # feast apply xóa object không có trong repo của nó: hai DAG phải chạy cùng bản feature_repo, Jenkins đổi cả hai Variable.
    feast = bag().get_dag("edai_feast_materialize")
    assert {render(t.image) for t in feast.tasks} == {"edai/feature-repo:dev"}
    ref = "localhost:5000/edai/feature-repo:abc"
    assert {render(t.image, None, {"edai_feast_image": ref}) for t in feast.tasks} == {ref}
    validate(dag, {"corpus_version": "v1.2-b_c"})
    for bad in ["V1", "../v1", "v1;id", "", "-v1"]:
        try:
            validate(dag, {"corpus_version": bad})
        except Exception:
            continue
        raise AssertionError(f"Param chấp nhận corpus_version sai: {bad!r}")


def test_feast_tasks_apply_the_same_feature_version():
    materialize = bag().get_dag("edai_feast_materialize")
    assert materialize.get_task("feast_apply").command == ["apply"]
    assert materialize.get_task("materialize").command == [
        "materialize.py", "--end", "{{ data_interval_end.isoformat() }}",
        "--report", "/data/feast/materialize/{{ ts_nodash }}.json"]
    # Mọi task `feast apply` (RAG và materialize) phải trỏ cùng một bản DP3, lấy từ Variable chứ không từ Param.
    for dag_id in ("edai_feast_materialize", "edai_rag_pipeline"):
        env = bag().get_dag(dag_id).get_task("feast_apply").environment
        assert render(env["FEAST_FEAT_VERSION"]) == "feat_v5"
        assert render(env["FEAST_FEAT_VERSION"], {"feat_version": "x"}, {"edai_feat_version": "feat_v4"}) == "feat_v4"


def test_secret_comes_from_connection():
    for dag_id in bag().dag_ids:
        for task in bag().get_dag(dag_id).tasks:
            env = getattr(task, "environment", None) or {}
            if "AWS_SECRET_ACCESS_KEY" in env:
                role = {"ingest_to_bronze": "bronze", "ingest_silver": "silver", "ingest_gold": "gold",
                        "build_features": "feat", "validate_bronze": "validator", "validate_silver": "validator",
                        "validate_gold": "validator", "validate_features": "validator"}.get(task.task_id)
                conn = "edai_minio"
                if role and os.environ.get("EDAI_BATCH_S3_MODE") == "scoped":
                    conn += "_" + role
                    assert task.auto_remove == "force", task.task_id
                for key, attr in (("AWS_SECRET_ACCESS_KEY", "password"), ("AWS_ACCESS_KEY_ID", "login"),
                                  ("S3_ENDPOINT_URL", "extra_dejson.endpoint_url")):
                    assert env[key] == "{{ conn." + conn + "." + attr + " }}", task.task_id
            if "FEAST_PG_PASSWORD" in env:
                assert env["FEAST_PG_PASSWORD"] == "{{ conn.edai_feast_pg.password }}", task.task_id


if __name__ == "__main__":
    failed = 0
    for name, fn in sorted((n, f) for n, f in globals().items() if n.startswith("test_") and callable(f)):
        try:
            fn()
            print(f"PASS {name}")
        except Exception as exc:  # noqa: BLE001
            failed += 1
            print(f"FAIL {name}: {exc!r}")
    sys.exit(1 if failed else 0)
