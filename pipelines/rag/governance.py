"""T21 (R09, R10): metadata của pipeline RAG và feature store lên DataHub, cùng cách làm với EDAI-1 (spark_jobs/datahub_emit.py).

Task emit_datahub của DAG edai_rag_pipeline gọi build_mcps sau validate (kể cả khi validate lỗi) và phát:
- Lineage `s3 rag-raw/documents` -> `s3 feast-offline/document_chunks` -> feature view `feast edai.document_chunks`.
- Mọi feature view trong registry, nối về nguồn của nó: `gold/feat_customer_orders_90d` (dataset EDAI-1) và
  Kafka `edai.clickstream` -> job Spark push (T20) -> `feast-offline/clickstream_features`.
- Schema, owner (nhóm data-platform), tag, glossary term Customer trên cột customer_id.
- DataFlow/DataJob Airflow cùng dạng URN với EDAI-1; mỗi check của rag_report là một assertion kèm kết quả lần chạy.
Tên dataset S3 là tên logic không gắn version (như EDAI-1): version và số dòng là thuộc tính của lần công bố mới nhất.
"""

import os
from urllib.parse import urlparse

from datahub.emitter import mce_builder as b
from datahub.emitter.mcp import MetadataChangeProposalWrapper as MCP
from datahub.metadata import schema_classes as m

OWNER = "urn:li:corpGroup:data-platform"
CUSTOMER_TERM = "urn:li:glossaryTerm:Customer"
RAG_DAG = "edai_rag_pipeline"
RAG_JOBS = ["chunk", "embed", "write_online", "validate"]
# push source -> (topic Kafka, DataFlow, DataJob) của job đẩy feature vào đó (T20, spark_jobs/stream_features_push.py).
PUSH_JOBS = {"clickstream_push": ("edai.clickstream", "edai_stream_features_push", "clickstream_feature_push")}


def source_dataset(path):
    """s3://bucket/.../<bảng>[.parquet][/] -> (bucket, bảng): bỏ version/run trong đường dẫn, như tên logic của EDAI-1."""
    parsed = urlparse(path)
    return parsed.netloc, parsed.path.rstrip("/").rsplit("/", 1)[-1].removesuffix(".parquet")


def s3_urn(bucket, table):
    """URN DataHub của một bảng trên MinIO."""
    return b.make_dataset_urn("s3", f"{bucket}/{table}", "PROD")


def kind(type_name):
    """Kiểu DataHub từ tên kiểu Arrow (`list<item: float>`, `int32`) hoặc Feast (`Array(Float32)`, `INT64`)."""
    t = type_name.lower()
    if t.startswith(("list", "array")):
        return m.ArrayTypeClass()
    for prefix, cls in (("timestamp", m.TimeTypeClass), ("unix", m.TimeTypeClass), ("int", m.NumberTypeClass),
                        ("float", m.NumberTypeClass), ("double", m.NumberTypeClass), ("string", m.StringTypeClass),
                        ("bool", m.BooleanTypeClass)):
        if t.startswith(prefix):
            return cls()
    return m.NullTypeClass()


def field(name, type_name, now_ms):
    """Cột của schema; customer_id gắn glossary term Customer."""
    terms = None
    if name == "customer_id":
        terms = m.GlossaryTermsClass(terms=[m.GlossaryTermAssociationClass(CUSTOMER_TERM)],
                                     auditStamp=m.AuditStampClass(now_ms, "urn:li:corpuser:datahub"))
    return m.SchemaFieldClass(fieldPath=name, type=m.SchemaFieldDataTypeClass(type=kind(type_name)),
                              nativeDataType=type_name, glossaryTerms=terms)


def dataset(urn, name, description, props, tags, subtype, now_ms, fields=(), platform="s3", upstreams=(), rows=None):
    """Các aspect của một dataset: mô tả, loại, tag, owner, schema, lineage, số dòng."""
    mcps = [
        MCP(entityUrn=urn, aspect=m.DatasetPropertiesClass(name=name, description=description,
                                                           customProperties={k: str(v) for k, v in props.items()})),
        MCP(entityUrn=urn, aspect=m.SubTypesClass(typeNames=[subtype])),
        MCP(entityUrn=urn, aspect=m.GlobalTagsClass(tags=[m.TagAssociationClass(b.make_tag_urn(t)) for t in tags])),
        MCP(entityUrn=urn, aspect=m.OwnershipClass(owners=[
            m.OwnerClass(owner=OWNER, type=m.OwnershipTypeClass.TECHNICAL_OWNER)])),
    ]
    if fields:
        mcps.append(MCP(entityUrn=urn, aspect=m.SchemaMetadataClass(
            schemaName=name, platform=b.make_data_platform_urn(platform), version=0, hash="",
            platformSchema=m.OtherSchemaClass(rawSchema=""), fields=list(fields))))
    if upstreams:
        mcps.append(MCP(entityUrn=urn, aspect=m.UpstreamLineageClass(upstreams=[
            m.UpstreamClass(dataset=u, type=m.DatasetLineageTypeClass.TRANSFORMED) for u in upstreams])))
    if rows is not None:
        mcps.append(MCP(entityUrn=urn, aspect=m.DatasetProfileClass(timestampMillis=now_ms, rowCount=int(rows),
                                                                    columnCount=len(fields) or None)))
    return mcps


def job(flow, name, description, inputs=(), outputs=(), upstream_jobs=()):
    """URN và aspect DataHub của một task trong flow: input, output và task chạy trước."""
    urn = b.make_data_job_urn_with_flow(flow, name)
    return urn, [
        MCP(entityUrn=urn, aspect=m.DataJobInfoClass(name=name, type="COMMAND", description=description, flowUrn=flow)),
        MCP(entityUrn=urn, aspect=m.DataJobInputOutputClass(inputDatasets=sorted(inputs), outputDatasets=sorted(outputs),
                                                            inputDatajobs=list(upstream_jobs))),
    ]


def feature_view_mcps(feature_views, entities, project, now_ms):
    """Mỗi feature view là dataset platform feast (schema = join key + feature) nối về nguồn offline của nó."""
    mcps, urns = [], {}
    for fv in feature_views:
        urn = urns[fv.name] = b.make_dataset_urn("feast", f"{project}.{fv.name}", "PROD")
        source = s3_urn(*source_dataset(fv.batch_source.path))
        fields = [field(*entities[e], now_ms) for e in fv.entities]
        fields += [field(f.name, str(f.dtype), now_ms) for f in fv.features]
        zone = fv.tags.get("zone", "")
        props = {"project": project, "entities": ",".join(fv.entities), "ttl_seconds": int(fv.ttl.total_seconds()),
                 "offline_source": fv.batch_source.path, "online_store": "postgres (pgvector)", "zone": zone}
        push = fv.stream_source.name if fv.stream_source is not None else None
        if push:
            props["push_source"] = push
        tags = ["feature-store", "synthetic"] + (["rag"] if zone == "rag" else [])
        mcps += dataset(urn, fv.name, fv.description or f"Feature view {fv.name} của Feast (project {project}).",
                        props, tags, "Feature View", now_ms, fields, platform="feast", upstreams=[source])
        if push in PUSH_JOBS:
            topic_name, flow_name, job_name = PUSH_JOBS[push]
            topic = b.make_dataset_urn("kafka", topic_name, "PROD")
            flow = b.make_data_flow_urn("spark", flow_name, "PROD")
            mcps += dataset(topic, topic_name, "Clickstream JSON (view, cart, order_placed) do generator phát.",
                            {"format": "json"}, ["synthetic", "stream"], "Topic", now_ms, platform="kafka")
            mcps += dataset(source, source_dataset(fv.batch_source.path)[1],
                            f"Bản offline của push source {push}: mỗi dòng là một cửa sổ 1 giờ của một khách hàng.",
                            {"path": fv.batch_source.path}, ["feature-store", "stream", "synthetic"], "Table", now_ms,
                            fields + [field(c, "timestamp", now_ms) for c in ("event_timestamp", "created")],
                            upstreams=[topic])
            mcps.append(MCP(entityUrn=flow, aspect=m.DataFlowInfoClass(
                name=flow_name, description="T20: Spark Structured Streaming, cửa sổ 1 giờ trượt 5 phút, push Feast")))
            mcps += job(flow, job_name, "Gom clickstream theo khách hàng rồi POST /push online_and_offline",
                        inputs=[topic], outputs=[source, urn])[1]
    return mcps, urns


def build_mcps(feature_views, entities, project, manifest, report, chunk_schema, raw_bucket, run_id, now_ms,
               airflow_url):
    """Toàn bộ MCP của một lần chạy RAG (không gọi mạng)."""
    version = report["corpus_version"]
    mcps = [MCP(entityUrn=CUSTOMER_TERM, aspect=m.GlossaryTermInfoClass(
        name="Customer", termSource="INTERNAL",
        definition="Khách hàng của sàn thương mại điện tử, khóa customer_id (dim_customer của EDAI-1)."))]
    fv_mcps, fv_urns = feature_view_mcps(feature_views, entities, project, now_ms)
    mcps += fv_mcps

    chunks_fv = next(fv for fv in feature_views if fv.name == "document_chunks")
    chunks_bucket, chunks_table = source_dataset(chunks_fv.batch_source.path)
    docs, chunks = s3_urn(raw_bucket, "documents"), s3_urn(chunks_bucket, chunks_table)
    mcps += dataset(docs, "documents", "Corpus Markdown tổng hợp tiếng Việt (chính sách, FAQ, mô tả sản phẩm).",
                    {"corpus_version": version, "corpus_sha256": manifest["corpus_sha256"],
                     "path": f"s3://{raw_bucket}/{version}/docs/"}, ["rag", "synthetic"], "Folder", now_ms,
                    [field(k, "string", now_ms) for k in ("doc_id", "doc_type", "path", "sha256")],
                    rows=len(manifest["documents"]))
    mcps += dataset(chunks, chunks_table, "Chunk 256 token (overlap 32) và embedding 384 chiều của corpus RAG.",
                    {"corpus_version": version, "embedding_model": report["embedding_model"],
                     "path": f"s3://{chunks_bucket}/{chunks_table}/corpus_version={version}/"},
                    ["rag", "feature-store", "synthetic"], "Table", now_ms,
                    [field(f.name, str(f.type), now_ms) for f in chunk_schema], upstreams=[docs], rows=report["chunks"])

    flow = b.make_data_flow_urn("airflow", RAG_DAG, "PROD")
    mcps.append(MCP(entityUrn=flow, aspect=m.DataFlowInfoClass(
        name=RAG_DAG, description="RAG: rag-raw -> chunk -> embedding -> Feast (offline Parquet + online pgvector)",
        externalUrl=f"{airflow_url}/dags/{RAG_DAG}/grid")))
    io = {"chunk": ([docs], []), "embed": ([], [chunks]), "write_online": ([chunks], [fv_urns["document_chunks"]]),
          "validate": ([docs, chunks, fv_urns["document_chunks"]], [])}
    previous = []
    for name in RAG_JOBS:
        urn, aspects = job(flow, name, f"Task {name} của {RAG_DAG}", *io[name], upstream_jobs=previous)
        mcps += aspects
        previous = [urn]

    # URN cố định theo tên check: mỗi lần chạy thêm một điểm vào lịch sử của cùng assertion.
    for name, ok in report["checks"].items():
        target = fv_urns["document_chunks"] if name.startswith(("online", "golden")) else chunks
        a_urn = b.make_assertion_urn(b.datahub_guid({"edai": "v1", "pipeline": RAG_DAG, "check": name}))
        detail = (f"recall@5={report['golden_recall_at_5']}" if name.startswith("golden")
                  else f"chunks={report['chunks']}, online_rows={report['online_rows']}")
        mcps += [
            MCP(entityUrn=a_urn, aspect=m.AssertionInfoClass(
                type=m.AssertionTypeClass.CUSTOM, description=f"validate: {name}",
                customAssertion=m.CustomAssertionInfoClass(type="EDAI RAG check", entity=target, logic=name))),
            MCP(entityUrn=a_urn, aspect=m.DataPlatformInstanceClass(platform=b.make_data_platform_urn("airflow"))),
            MCP(entityUrn=a_urn, aspect=m.AssertionRunEventClass(
                timestampMillis=now_ms, runId=run_id, asserteeUrn=target, assertionUrn=a_urn,
                status=m.AssertionRunStatusClass.COMPLETE,
                result=m.AssertionResultClass(
                    type=m.AssertionResultTypeClass.SUCCESS if ok else m.AssertionResultTypeClass.FAILURE,
                    nativeResults={"detail": detail, "corpus_version": version}))),
        ]
    return mcps


def emit(mcps, gms_url, token=None):
    """Gửi lên GMS; lỗi mạng hay GMS từ chối thì raise để task Airflow fail."""
    from datahub.emitter.rest_emitter import DatahubRestEmitter

    os.environ.setdefault("DATAHUB_TELEMETRY_ENABLED", "false")
    emitter = DatahubRestEmitter(gms_server=gms_url, token=token or None)
    emitter.test_connection()
    for mcp in mcps:
        emitter.emit(mcp)
    emitter.close()
