"""Governance RAG + feature store (T21, R10): lineage, assertion, owner, glossary; không cần DataHub GMS.

Chạy trong image edai/rag-tasks (có Feast, SDK DataHub), lệnh ở docs/edai2/rag_pipeline.md.
"""

import json

import pytest
from datahub.metadata import schema_classes as m

import definitions as d
from pipelines.rag import governance as g, tasks

ENTITIES = {e.name: (e.join_key, e.value_type.name) for e in (d.customer, d.chunk)}
FVS = [d.customer_orders_90d, d.customer_clickstream_live, d.document_chunks]
MANIFEST = {"corpus_sha256": "ab" * 32, "documents": [{"doc_id": "faq-1"}, {"doc_id": "faq-2"}]}
REPORT = {"corpus_version": "v1", "embedding_model": "intfloat/multilingual-e5-small@rev", "chunks": 5, "online_rows": 5,
          "golden_recall_at_5": 1.0, "checks": {"chunk_ids_unique": True, "online_rows_equal_offline": False,
                                                "golden_recall_at_5_at_least_0.9": True}}
S3 = "urn:li:dataset:(urn:li:dataPlatform:s3,{},PROD)"
FEAST = "urn:li:dataset:(urn:li:dataPlatform:feast,edai.{},PROD)"


@pytest.fixture(scope="module")
def aspects():
    mcps = g.build_mcps(FVS, ENTITIES, "edai", MANIFEST, REPORT, tasks.SCHEMA, "rag-raw", "manual__1", 1_000,
                        "http://airflow")
    by = {}
    for mcp in mcps:
        by.setdefault((mcp.entityUrn, type(mcp.aspect).__name__), []).append(mcp.aspect)
    return by


def upstreams(aspects, urn):
    return [u.dataset for u in aspects[(urn, "UpstreamLineageClass")][0].upstreams]


def test_rag_lineage_documents_to_chunks_to_feature_view(aspects):
    assert upstreams(aspects, S3.format("feast-offline/document_chunks")) == [S3.format("rag-raw/documents")]
    assert upstreams(aspects, FEAST.format("document_chunks")) == [S3.format("feast-offline/document_chunks")]


def test_feature_views_link_to_their_sources(aspects):
    # Cùng URN với dataset EDAI-1 (spark_jobs/datahub_emit.py), nên lineage nối tiếp về Gold -> Silver -> Bronze.
    assert upstreams(aspects, FEAST.format("customer_orders_90d")) == [S3.format("gold/feat_customer_orders_90d")]
    offline = S3.format("feast-offline/clickstream_features")
    topic = "urn:li:dataset:(urn:li:dataPlatform:kafka,edai.clickstream,PROD)"
    assert upstreams(aspects, FEAST.format("customer_clickstream_live")) == [offline]
    assert upstreams(aspects, offline) == [topic]
    job = "urn:li:dataJob:(urn:li:dataFlow:(spark,edai_stream_features_push,PROD),clickstream_feature_push)"
    io = aspects[(job, "DataJobInputOutputClass")][0]
    assert io.inputDatasets == [topic]
    assert set(io.outputDatasets) == {offline, FEAST.format("customer_clickstream_live")}


def test_rag_tasks_are_chained_in_dag_order(aspects):
    flow = "urn:li:dataFlow:(airflow,edai_rag_pipeline,PROD)"
    urn = {n: f"urn:li:dataJob:({flow},{n})" for n in g.RAG_JOBS}
    assert aspects[(urn["embed"], "DataJobInputOutputClass")][0].inputDatajobs == [urn["chunk"]]
    assert aspects[(urn["validate"], "DataJobInputOutputClass")][0].inputDatajobs == [urn["write_online"]]
    assert aspects[(urn["write_online"], "DataJobInputOutputClass")][0].outputDatasets == [FEAST.format("document_chunks")]


def test_every_check_is_an_assertion_with_its_result(aspects):
    runs = [a for (_, kind), items in aspects.items() if kind == "AssertionRunEventClass" for a in items]
    assert len(runs) == len(REPORT["checks"])
    results = {aspects[(r.assertionUrn, "AssertionInfoClass")][0].description: (r.result.type, r.asserteeUrn, r.runId)
               for r in runs}
    assert results["validate: chunk_ids_unique"] == ("SUCCESS", S3.format("feast-offline/document_chunks"), "manual__1")
    assert results["validate: online_rows_equal_offline"][:2] == ("FAILURE", FEAST.format("document_chunks"))
    assert results["validate: golden_recall_at_5_at_least_0.9"][1] == FEAST.format("document_chunks")


def test_owner_tags_and_customer_glossary_term(aspects):
    datasets = {urn for urn, kind in aspects if kind == "DatasetPropertiesClass"}
    assert len(datasets) == 7  # 3 feature view, documents, chunks, clickstream offline, topic Kafka
    for urn in datasets:
        assert aspects[(urn, "OwnershipClass")][0].owners[0].owner == g.OWNER
    fields = {f.fieldPath: f for f in aspects[(FEAST.format("customer_orders_90d"), "SchemaMetadataClass")][0].fields}
    assert fields["customer_id"].glossaryTerms.terms[0].urn == g.CUSTOMER_TERM
    assert fields["f_customer_total_orders_90d"].glossaryTerms is None
    tags = aspects[(FEAST.format("document_chunks"), "GlobalTagsClass")][0].tags
    assert {t.tag for t in tags} == {"urn:li:tag:feature-store", "urn:li:tag:synthetic", "urn:li:tag:rag"}


@pytest.mark.parametrize("type_name, expected", [
    ("list<item: float>", m.ArrayTypeClass), ("Array(Float32)", m.ArrayTypeClass),
    ("timestamp[us, tz=UTC]", m.TimeTypeClass), ("int32", m.NumberTypeClass), ("INT64", m.NumberTypeClass),
    ("Float64", m.NumberTypeClass), ("String", m.StringTypeClass), ("STRING", m.StringTypeClass),
    ("bool", m.BooleanTypeClass), ("map<string, int>", m.NullTypeClass),
])
def test_type_mapping(type_name, expected):
    assert type(g.kind(type_name)) is expected


@pytest.mark.parametrize("path, expected", [
    ("s3://gold/_features/feat_v4/runs/r1/feat_customer_orders_90d/", ("gold", "feat_customer_orders_90d")),
    ("s3://feast-offline/clickstream_features.parquet", ("feast-offline", "clickstream_features")),
    ("s3://feast-offline/document_chunks/", ("feast-offline", "document_chunks")),
])
def test_source_dataset_drops_version_from_path(path, expected):
    assert g.source_dataset(path) == expected


def test_emit_skips_without_gms_and_keeps_validate_result(tmp_path, monkeypatch):
    monkeypatch.setattr(tasks, "WORK", tmp_path)
    monkeypatch.setenv("EDAI_AIRFLOW_RUN_ID", "manual__2026-12-16T10:00:00+00:00")
    monkeypatch.delenv("DATAHUB_GMS_URL", raising=False)
    (tmp_path / "v1").mkdir()
    report = tmp_path / "v1" / "rag_report.json"
    report.write_text(json.dumps({**REPORT, "passed": False, "run_id": tasks.run_id()}))
    assert tasks.emit_datahub("v1") == {"passed": False, "datahub": "skipped: DATAHUB_GMS_URL trống"}
    assert tasks.main(["emit-datahub", "--corpus-version", "v1"]) == 1  # validate lỗi thì task emit cũng lỗi


def test_emit_refuses_a_report_from_another_run(tmp_path, monkeypatch):
    monkeypatch.setattr(tasks, "WORK", tmp_path)
    monkeypatch.setenv("EDAI_AIRFLOW_RUN_ID", "manual__new")
    (tmp_path / "v1").mkdir()
    (tmp_path / "v1" / "rag_report.json").write_text(json.dumps({**REPORT, "passed": True, "run_id": "manual__old"}))
    with pytest.raises(ValueError, match="manual__old"):
        tasks.emit_datahub("v1")
