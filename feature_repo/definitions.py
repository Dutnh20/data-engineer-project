"""Định nghĩa Feast của EDAI-2: entity, nguồn, feature view và feature service (docs/plan/05 §3).

Đường dẫn dữ liệu đọc từ biến môi trường lúc `feast apply`, nên mỗi lần apply ghi đường dẫn đã chọn vào registry.
Airflow truyền FEAST_FEAT_VERSION (Variable edai_feat_version) cho mọi task chạy `feast apply`, nên DAG RAG và DAG
materialize (T19) luôn trỏ nguồn khách hàng vào cùng một bản DP3 đã công bố; FEAST_CUSTOMER_FEATURES_PATH ghi đè thẳng.
"""

import json
import os
import re
from datetime import timedelta

from feast import Entity, FeatureService, FeatureView, Field, FileSource, PushSource, ValueType
from feast.types import Array, Float32, Float64, Int32, Int64, String

S3_ENDPOINT = os.environ.get("FEAST_S3_ENDPOINT", "http://minio:9000")


def published_features_path(feat_version: str) -> str:
    """s3:// của feat_customer_orders_90d mà DP3 công bố cho feat_version (marker _SUCCESS.json ghi một lần)."""
    if not re.fullmatch(r"[A-Za-z0-9_-]+", feat_version):
        raise ValueError(f"feat_version không hợp lệ: {feat_version!r}")
    import s3fs

    fs = s3fs.S3FileSystem(client_kwargs={"endpoint_url": S3_ENDPOINT})
    marker = json.loads(fs.cat(f"gold/_features/{feat_version}/_SUCCESS.json"))
    return marker["tables"]["feat_customer_orders_90d"].replace("s3a://", "s3://", 1)  # Spark ghi s3a://


CUSTOMER_FEATURES_PATH = os.environ.get("FEAST_CUSTOMER_FEATURES_PATH")
if not CUSTOMER_FEATURES_PATH:
    _feat_version = os.environ.get("FEAST_FEAT_VERSION")
    CUSTOMER_FEATURES_PATH = (published_features_path(_feat_version) if _feat_version else
                              "s3://gold/_features/feat_v3/runs/20261206T094102Z-e95c15ebcc1e/feat_customer_orders_90d/")
OFFLINE_BUCKET = os.environ.get("FEAST_OFFLINE_BUCKET", "feast-offline")
EMBEDDING_DIM = 384  # intfloat/multilingual-e5-small

customer = Entity(name="customer", join_keys=["customer_id"], value_type=ValueType.INT64,
                  description="Khách hàng (dim_customer.customer_id)")
chunk = Entity(name="chunk", join_keys=["chunk_id"], value_type=ValueType.STRING,
               description="Đoạn văn bản RAG, chunk_id = sha256(corpus_version, doc_id, chunk_index)[:16]")

# Batch: bảng feat_customer_orders_90d do DP3 (EDAI-1) ghi vào zone Gold.
customer_orders_source = FileSource(
    name="customer_orders_90d_source",
    path=CUSTOMER_FEATURES_PATH,
    timestamp_field="event_timestamp",
    created_timestamp_column="created",
    s3_endpoint_override=S3_ENDPOINT,
)

# TTL 2 ngày: snapshot chạy hằng ngày, cộng 1 ngày trễ cho phép.
customer_orders_90d = FeatureView(
    name="customer_orders_90d",
    entities=[customer],
    ttl=timedelta(days=2),
    schema=[
        Field(name="f_customer_total_orders_90d", dtype=Int64),
        Field(name="f_customer_completed_orders_90d", dtype=Int64),
        Field(name="f_customer_total_spend_vnd_90d", dtype=Int64),
        Field(name="f_customer_avg_order_value_vnd_90d", dtype=Float64),
        Field(name="f_customer_days_since_last_order", dtype=Int32),
    ],
    source=customer_orders_source,
    tags={"owner": "data-platform", "zone": "gold"},
)

# Streaming: job Spark gom clickstream theo cửa sổ 1 giờ rồi push ONLINE_AND_OFFLINE; batch source là bản offline.
# shortcut: Dask ghi push offline bằng cách viết lại cả một file (init_offline.py tạo file rỗng), không an toàn khi
# nhiều writer cùng lúc; đủ cho một job push tuần tự cỡ bài tập, lớn hơn thì đổi offline store (DuckDB/Iceberg).
# created: cửa sổ đang mở được push lại mỗi micro-batch với cùng event_timestamp; join point-in-time lấy bản mới nhất.
clickstream_offline = FileSource(
    name="clickstream_features_offline",
    path=f"s3://{OFFLINE_BUCKET}/clickstream_features.parquet",
    timestamp_field="event_timestamp",
    created_timestamp_column="created",
    s3_endpoint_override=S3_ENDPOINT,
)
clickstream_push = PushSource(name="clickstream_push", batch_source=clickstream_offline)

customer_clickstream_live = FeatureView(
    name="customer_clickstream_live",
    entities=[customer],
    ttl=timedelta(days=1),
    schema=[
        Field(name="views_1h", dtype=Int64),
        Field(name="add_to_cart_1h", dtype=Int64),
        Field(name="checkouts_1h", dtype=Int64),
        Field(name="distinct_products_1h", dtype=Int64),
    ],
    source=clickstream_push,
    tags={"owner": "data-platform", "zone": "stream"},
)

# RAG: chunk + embedding do DAG edai_rag_pipeline (T18) ghi; tìm bằng pgvector, cosine.
# Mọi file trong thư mục phải cùng schema (embedding list<float32>, event_timestamp/created timestamp[us, UTC]):
# Dask đọc cả thư mục theo một schema, lệch kiểu (double, ns) làm materialize lỗi.
document_chunks_source = FileSource(
    name="document_chunks_source",
    path=os.environ.get("FEAST_CHUNKS_PATH", f"s3://{OFFLINE_BUCKET}/document_chunks/"),
    timestamp_field="event_timestamp",
    created_timestamp_column="created",
    s3_endpoint_override=S3_ENDPOINT,
)

document_chunks = FeatureView(
    name="document_chunks",
    entities=[chunk],
    ttl=timedelta(0),  # 0 = không hết hạn: chunk giữ nguyên đến corpus version sau
    schema=[
        Field(name="chunk_text", dtype=String),
        Field(name="doc_id", dtype=String),
        Field(name="doc_type", dtype=String),
        Field(name="embedding", dtype=Array(Float32), vector_index=True, vector_length=EMBEDDING_DIM,
              vector_search_metric="cosine"),  # ghi đè distance_metric lúc truy vấn; Postgres chỉ nhận chữ thường
    ],
    source=document_chunks_source,
    tags={"owner": "data-platform", "zone": "rag"},
)

# feature-mcp đọc ngữ cảnh khách hàng cho agent qua service này.
agent_customer_context = FeatureService(name="agent_customer_context",
                                        features=[customer_orders_90d, customer_clickstream_live])
# Feature huấn luyện mô hình mua lại 7 ngày (docs/plan/06); KFP lấy point-in-time từ offline store,
# ml-mcp đọc online đúng service này nên feature lúc dự đoán trùng với lúc huấn luyện.
purchase_model_v1 = FeatureService(name="purchase_model_v1", features=[customer_orders_90d])
