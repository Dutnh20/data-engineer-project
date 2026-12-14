"""Đẩy metadata của một zone đã validate lên DataHub: dataset + schema, lineage, pipeline Airflow và assertions.

Gọi từ validate stage (spark_jobs/validate_zone.py) khi có biến môi trường DATAHUB_GMS_URL; không có thì bỏ qua.
Mỗi lần chạy phát (idempotent, URN cố định nên chạy lại chỉ cập nhật):
- Dataset `s3://<bucket>/<bảng>` (tên logic, không gắn version) với schema đọc từ footer Parquet trên MinIO,
  thuộc tính của snapshot (version, run_id, số dòng, đường dẫn) và profile số dòng/số cột.
- Lineage cấp bảng: nguồn -> Bronze -> Silver -> Gold -> feature (bảng UPSTREAMS lấy theo code các job).
- DataFlow/DataJob dạng `airflow` (cùng URN mà plugin Airflow của DataHub dùng): task ingest có input/output,
  task validate có input là các bảng của zone.
- Assertion cho mọi kiểm tra của validate stage và mọi quality check mà job Spark ghi vào report,
  kèm kết quả lần chạy (SUCCESS/FAILURE) để tab Quality hiển thị lịch sử.
"""
import os
import re
import time
from urllib.parse import urlparse

SOURCE_BUCKET = "source-department"
SOURCE_TABLES = ["customers", "products", "orders", "order_items", "payments", "customer_changes"]

# zone -> DAG, task ingest, task validate, bucket logic cho tên dataset.
ZONES = {
    "bronze": {"dag": "edai_dp1_ingest_bronze", "ingest": "ingest_to_bronze", "validate": "validate_bronze",
               "bucket": "bronze"},
    "silver": {"dag": "edai_dp2_bronze_to_gold", "ingest": "ingest_silver", "validate": "validate_silver",
               "bucket": "silver"},
    "gold": {"dag": "edai_dp2_bronze_to_gold", "ingest": "ingest_gold", "validate": "validate_gold",
             "bucket": "gold"},
    "feat": {"dag": "edai_dp3_feature_table", "ingest": "build_features", "validate": "validate_features",
             "bucket": "gold"},
}
DAG_DESCRIPTIONS = {
    "edai_dp1_ingest_bronze": "DP1: source-department (MinIO) -> Bronze, kiểm SHA256/schema/số dòng rồi validate",
    "edai_dp2_bronze_to_gold": "DP2: Bronze -> Silver (chuẩn hóa, khử trùng, SCD2) -> Gold (star schema), validate từng zone",
    "edai_dp3_feature_table": "DP3: Gold -> bảng feature point-in-time feat_customer_orders_<N>d",
}

# Lineage cấp bảng, lấy theo các phép đọc/join trong silver_transforms.py, gold_transforms.py, feat_customer_orders.py.
UPSTREAMS = {
    **{("bronze", t): [(SOURCE_BUCKET, t)] for t in SOURCE_TABLES},
    **{("silver", f"stg_{t}"): [("bronze", t)] for t in SOURCE_TABLES},
    ("silver", "stg_customer_history"): [("silver", "stg_customer_changes")],
    ("gold", "dim_customer"): [("silver", "stg_customer_history"), ("silver", "stg_customers")],
    ("gold", "dim_product"): [("silver", "stg_products")],
    ("gold", "dim_date"): [("silver", "stg_orders")],
    ("gold", "fact_orders"): [("silver", "stg_orders"), ("silver", "stg_customer_history")],
    ("gold", "fact_order_items"): [("silver", "stg_order_items"), ("silver", "stg_products"), ("gold", "fact_orders")],
    ("gold", "fact_payment_attempts"): [("silver", "stg_payments"), ("gold", "fact_orders")],
    ("gold", "agg_daily_sales"): [("gold", "fact_orders"), ("gold", "fact_order_items"), ("gold", "dim_date"),
                                  ("gold", "dim_product")],
    ("gold", "agg_customer_ltv"): [("gold", "fact_orders"), ("gold", "dim_customer")],
}
FEAT_UPSTREAMS = [("gold", "fact_orders"), ("gold", "dim_customer")]

# Tiền tố trong tên quality check -> bảng (ngoài trường hợp tên check bắt đầu đúng bằng tên bảng).
CHECK_ALIASES = {
    "silver": {"items": "stg_order_items", "changes": "stg_customer_changes", "history": "stg_customer_history"},
    "gold": {"fact_items": "fact_order_items", "fact_payments": "fact_payment_attempts"},
}
ASSERTION_PLATFORM = "airflow"


def dataset_name(bucket, table):
    """Tên logic của dataset trong DataHub (không gắn version: version là thuộc tính của snapshot)."""
    return f"{bucket}/{table}"


def zone_tables(zone, report, window_days):
    """Danh sách bảng của zone theo report đã công bố."""
    if zone == "feat":
        return [report.get("table") or f"feat_customer_orders_{window_days}d"]
    return sorted(report.get("tables", {}))


def upstreams_of(zone, table):
    """Bảng nguồn trực tiếp của một bảng."""
    if zone == "feat":
        return FEAT_UPSTREAMS
    return UPSTREAMS.get((ZONES[zone]["bucket"], table), [])


def table_for_check(zone, check_name, tables):
    """Bảng mà một quality check nói tới (khớp tiền tố dài nhất theo ranh giới `_`); None nếu là check cấp zone."""
    candidates = {t: t for t in tables}
    for t in tables:  # silver: stg_orders <- "orders_..."
        if t.startswith("stg_"):
            candidates[t[4:]] = t
    for alias, table in CHECK_ALIASES.get(zone, {}).items():
        if table in tables:
            candidates[alias] = table
    name = check_name.strip()
    for prefix in sorted(candidates, key=len, reverse=True):
        if name == prefix or name.startswith(prefix + "_") or name.startswith(prefix + " "):
            return candidates[prefix]
    return None


def collect_checks(zone, results, report, tables):
    """Gộp kiểm tra của validate stage và quality check của job thành (tên, ok, chi tiết, bảng|None)."""
    checks = [(f"validate: {r['check']}", r["ok"], r.get("detail", ""), table_for_check(zone, r["check"], tables))
              for r in results]
    if zone == "feat":
        job_checks = [(c["check"], c["ok"], c.get("detail", "")) for c in report.get("checks", [])]
    else:
        job_checks = [(c["check"], c.get("passed") is True,
                       c.get("detail", c.get("bad_rows", ""))) for c in report.get("quality_checks", [])]
    checks += [(f"job: {name}", ok, detail, table_for_check(zone, name, tables)) for name, ok, detail in job_checks]
    return checks


def s3_filesystem(endpoint):
    """pyarrow S3FileSystem trỏ tới MinIO, dùng credentials trong môi trường."""
    from pyarrow import fs

    parsed = urlparse(endpoint)
    return fs.S3FileSystem(endpoint_override=parsed.netloc, scheme=parsed.scheme or "http",
                           access_key=os.environ.get("AWS_ACCESS_KEY_ID"),
                           secret_key=os.environ.get("AWS_SECRET_ACCESS_KEY"), region="us-east-1")


def first_parquet(store, prefix):
    """Key của file Parquet đầu tiên dưới prefix (None nếu không có)."""
    keys = sorted(o["key"] for o in store.listing(prefix) if o["key"].endswith(".parquet"))
    return keys[0] if keys else None


def table_prefix(zone, version, table, report):
    """Prefix trong bucket chứa file Parquet của bảng."""
    if zone == "bronze":
        return f"{version}/source_files/{table}/"
    path = report.get("path") if zone == "feat" else report["tables"][table].get("path", "")
    parsed = urlparse(path)  # s3a://bucket/<prefix>
    return parsed.path.lstrip("/").rstrip("/") + "/"


def arrow_fields(schema):
    """Chuyển schema pyarrow thành SchemaField của DataHub."""
    import pyarrow.types as pat
    from datahub.metadata import schema_classes as m

    fields = []
    for field in schema:
        t = field.type
        if pat.is_boolean(t):
            kind = m.BooleanTypeClass()
        elif pat.is_integer(t) or pat.is_floating(t) or pat.is_decimal(t):
            kind = m.NumberTypeClass()
        elif pat.is_string(t) or pat.is_large_string(t):
            kind = m.StringTypeClass()
        elif pat.is_timestamp(t):
            kind = m.TimeTypeClass()
        elif pat.is_date(t):
            kind = m.DateTypeClass()
        elif pat.is_binary(t) or pat.is_large_binary(t):
            kind = m.BytesTypeClass()
        else:
            kind = m.NullTypeClass()
        fields.append(m.SchemaFieldClass(fieldPath=field.name, type=m.SchemaFieldDataTypeClass(type=kind),
                                         nativeDataType=str(t), nullable=field.nullable))
    return fields


def build_mcps(zone, version, report, results, store, endpoint, window_days, run_id, now_ms):
    """Toàn bộ MetadataChangeProposal cho một lần validate (không gọi mạng ngoài việc đọc footer Parquet)."""
    import pyarrow.parquet as pq
    from datahub.emitter import mce_builder as b
    from datahub.emitter.mcp import MetadataChangeProposalWrapper as MCP
    from datahub.metadata import schema_classes as m

    info = ZONES[zone]
    bucket = info["bucket"]
    tables = zone_tables(zone, report, window_days)
    urn = {t: b.make_dataset_urn("s3", dataset_name(bucket, t), "PROD") for t in tables}
    rows = ({tables[0]: report.get("rows")} if zone == "feat"
            else {t: v.get("rows") for t, v in report.get("tables", {}).items()})
    filesystem = s3_filesystem(endpoint)
    mcps = []
    for table in tables:
        key = first_parquet(store, table_prefix(zone, version, table, report))
        schema = pq.read_schema(f"{store.bucket}/{key}", filesystem=filesystem) if key else None
        props = {"zone": zone, "version": version, "run_id": str(report.get("run_id", "")),
                 "rows": str(rows.get(table)), "bucket": store.bucket,
                 "path": f"s3://{store.bucket}/{table_prefix(zone, version, table, report)}",
                 "validated_at_ms": str(now_ms)}
        mcps += [
            MCP(entityUrn=urn[table], aspect=m.DatasetPropertiesClass(
                name=table, description=f"Bảng {table} của zone {zone} (snapshot {version}).", customProperties=props)),
            MCP(entityUrn=urn[table], aspect=m.SubTypesClass(typeNames=["Table"])),
            MCP(entityUrn=urn[table], aspect=m.GlobalTagsClass(tags=[m.TagAssociationClass(b.make_tag_urn(zone))])),
        ]
        if schema is not None:
            mcps.append(MCP(entityUrn=urn[table], aspect=m.SchemaMetadataClass(
                schemaName=table, platform=b.make_data_platform_urn("s3"), version=0, hash="",
                platformSchema=m.OtherSchemaClass(rawSchema=str(schema)), fields=arrow_fields(schema))))
        if rows.get(table) is not None:
            mcps.append(MCP(entityUrn=urn[table], aspect=m.DatasetProfileClass(
                timestampMillis=now_ms, rowCount=int(rows[table]),
                columnCount=len(schema) if schema is not None else None)))
        if zone == "bronze":
            # Bảng nguồn: DP1 đã kiểm SHA256 + schema nên schema nguồn trùng bản sao Bronze.
            src = b.make_dataset_urn("s3", dataset_name(SOURCE_BUCKET, table), "PROD")
            prefix = str(report.get("source_prefix", ""))
            mcps += [
                MCP(entityUrn=src, aspect=m.DatasetPropertiesClass(
                    name=table, description=f"Bảng nguồn {table} do generator ghi lên MinIO (prefix {prefix}).",
                    customProperties={"zone": "source", "bucket": SOURCE_BUCKET, "prefix": prefix,
                                      "source_fingerprint": str(report.get("source_fingerprint", ""))})),
                MCP(entityUrn=src, aspect=m.SubTypesClass(typeNames=["Table"])),
                MCP(entityUrn=src, aspect=m.GlobalTagsClass(tags=[m.TagAssociationClass(b.make_tag_urn("source"))])),
            ]
            if schema is not None:
                mcps.append(MCP(entityUrn=src, aspect=m.SchemaMetadataClass(
                    schemaName=table, platform=b.make_data_platform_urn("s3"), version=0, hash="",
                    platformSchema=m.OtherSchemaClass(rawSchema=str(schema)), fields=arrow_fields(schema))))
        ups = upstreams_of(zone, table)
        if ups:
            mcps.append(MCP(entityUrn=urn[table], aspect=m.UpstreamLineageClass(upstreams=[
                m.UpstreamClass(dataset=b.make_dataset_urn("s3", dataset_name(bkt, t), "PROD"),
                                type=m.DatasetLineageTypeClass.TRANSFORMED) for bkt, t in ups])))

    # Pipeline Airflow: cùng dạng URN với plugin DataHub cho Airflow.
    flow = b.make_data_flow_urn("airflow", info["dag"], "PROD")
    base_url = os.environ.get("EDAI_AIRFLOW_BASE_URL", "http://localhost:8085")
    inputs = sorted({b.make_dataset_urn("s3", dataset_name(bkt, t), "PROD")
                     for table in tables for bkt, t in upstreams_of(zone, table)} - set(urn.values()))
    ingest = b.make_data_job_urn_with_flow(flow, info["ingest"])
    validate = b.make_data_job_urn_with_flow(flow, info["validate"])
    mcps += [
        MCP(entityUrn=flow, aspect=m.DataFlowInfoClass(name=info["dag"], description=DAG_DESCRIPTIONS[info["dag"]],
                                                       externalUrl=f"{base_url}/dags/{info['dag']}/grid")),
        MCP(entityUrn=ingest, aspect=m.DataJobInfoClass(name=info["ingest"], type="COMMAND",
                                                       description=f"Ghi zone {zone}", flowUrn=flow)),
        MCP(entityUrn=ingest, aspect=m.DataJobInputOutputClass(inputDatasets=inputs, outputDatasets=sorted(urn.values()))),
        MCP(entityUrn=validate, aspect=m.DataJobInfoClass(name=info["validate"], type="COMMAND",
                                                         description=f"Validate zone {zone}, phát assertions",
                                                         flowUrn=flow)),
        MCP(entityUrn=validate, aspect=m.DataJobInputOutputClass(inputDatasets=sorted(urn.values()), outputDatasets=[],
                                                                inputDatajobs=[ingest])),
    ]

    # Assertions: URN cố định theo (zone, bảng, tên check) để lịch sử các lần chạy dồn vào cùng một assertion.
    for name, ok, detail, table in collect_checks(zone, results, report, tables):
        for target in ([table] if table else tables):
            a_urn = b.make_assertion_urn(b.datahub_guid({"edai": "v1", "zone": zone, "table": target, "check": name}))
            mcps += [
                MCP(entityUrn=a_urn, aspect=m.AssertionInfoClass(
                    type=m.AssertionTypeClass.CUSTOM, description=name,
                    customAssertion=m.CustomAssertionInfoClass(type="EDAI quality check", entity=urn[target],
                                                               logic=name))),
                MCP(entityUrn=a_urn, aspect=m.DataPlatformInstanceClass(
                    platform=b.make_data_platform_urn(ASSERTION_PLATFORM))),
                MCP(entityUrn=a_urn, aspect=m.AssertionRunEventClass(
                    timestampMillis=now_ms, runId=run_id, asserteeUrn=urn[target], assertionUrn=a_urn,
                    status=m.AssertionRunStatusClass.COMPLETE,
                    result=m.AssertionResultClass(
                        type=m.AssertionResultTypeClass.SUCCESS if ok else m.AssertionResultTypeClass.FAILURE,
                        nativeResults={"detail": str(detail)[:500], "version": version}))),
            ]
    return mcps


def emit_zone(zone, version, report, results, store, endpoint, window_days, gms_url, token=None):
    """Phát metadata lên DataHub; trả về số MCP đã gửi. Lỗi mạng/validation của GMS được raise."""
    from datahub.emitter.rest_emitter import DatahubRestEmitter

    os.environ.setdefault("DATAHUB_TELEMETRY_ENABLED", "false")
    run_id = os.environ.get("EDAI_AIRFLOW_RUN_ID") or str(report.get("run_id", "manual"))
    run_id = re.sub(r"[^A-Za-z0-9_.:+-]", "_", run_id)
    mcps = build_mcps(zone, version, report, results, store, endpoint, window_days, run_id, int(time.time() * 1000))
    emitter = DatahubRestEmitter(gms_server=gms_url, token=token or None)
    emitter.test_connection()
    for mcp in mcps:
        emitter.emit(mcp)
    emitter.close()
    return len(mcps)
