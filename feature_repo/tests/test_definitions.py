"""Unit test cho definitions.py: không cần PostgreSQL hay MinIO, chỉ kiểm cấu trúc repo Feast theo docs/plan/05 §3."""

from datetime import timedelta

import definitions as d
from feast import PushSource


def test_entities_join_keys():
    assert d.customer.join_key == "customer_id"
    assert d.chunk.join_key == "chunk_id"


def test_feature_view_schemas_and_ttl():
    expected = {
        "customer_orders_90d": ({"f_customer_total_orders_90d", "f_customer_completed_orders_90d",
                                 "f_customer_total_spend_vnd_90d", "f_customer_avg_order_value_vnd_90d",
                                 "f_customer_days_since_last_order"}, timedelta(days=2)),
        "customer_clickstream_live": ({"views_1h", "add_to_cart_1h", "checkouts_1h", "distinct_products_1h"},
                                      timedelta(days=1)),
        "document_chunks": ({"chunk_text", "doc_id", "doc_type", "embedding"}, timedelta(0)),
    }
    views = {fv.name: fv for fv in (d.customer_orders_90d, d.customer_clickstream_live, d.document_chunks)}
    assert set(views) == set(expected)
    for name, (features, ttl) in expected.items():
        assert {f.name for f in views[name].features} == features, name
        assert views[name].ttl == ttl, name


def test_live_view_is_fed_by_push_source_with_offline_copy():
    assert isinstance(d.customer_clickstream_live.stream_source, PushSource)
    # Dask offline_write_batch đọc và ghi lại đúng một file, không phải thư mục.
    assert d.clickstream_push.batch_source.path.endswith("/clickstream_features.parquet")


def test_embedding_is_a_cosine_vector_index_of_model_dimension():
    embedding = next(f for f in d.document_chunks.features if f.name == "embedding")
    assert embedding.vector_index is True
    assert embedding.vector_length == d.EMBEDDING_DIM == 384
    assert embedding.vector_search_metric == "cosine"


def test_feature_services():
    def views(service):
        return {p.name for p in service.feature_view_projections}

    assert views(d.agent_customer_context) == {"customer_orders_90d", "customer_clickstream_live"}
    assert views(d.purchase_model_v1) == {"customer_orders_90d"}


def test_sources_use_minio_endpoint():
    for source in (d.customer_orders_source, d.clickstream_offline, d.document_chunks_source):
        assert source.path.startswith("s3://")
        assert source.s3_endpoint_override == d.S3_ENDPOINT
