"""Kiểm tra repo Feast trên hạ tầng thật (PostgreSQL + pgvector, MinIO), chạy sau `feast apply`.

Việc 1-3 theo tiêu chí T17 và spike vector D6 (docs/edai2/infrastructure.md):
1. materialize customer_orders_90d rồi đọc online một khách, so với giá trị trong Parquet nguồn;
2. push một dòng clickstream ONLINE_AND_OFFLINE rồi đọc lại ở cả online và offline;
3. ghi 1 000 chunk vector ngẫu nhiên, materialize, truy vấn top-5 cosine: chunk gốc phải đứng đầu;
4. online đang giữ một bản DP3 khác: materialize.py phải thay hết bằng bản hiện tại, chạy lại thì không nạp gì.
In một dòng JSON kết quả; thoát mã 1 nếu có kiểm tra sai.
"""

import json
import os
import sys
import tempfile
import time
from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd
from feast import FeatureStore
from feast.data_source import PushMode

import definitions as d
import materialize

storage = {"client_kwargs": {"endpoint_url": d.S3_ENDPOINT}}  # bucket và file push do init_offline.py tạo
store = FeatureStore(repo_path=".")
now = datetime.now(timezone.utc)
checks, report = {}, {}

# 1. Batch feature: giá trị online phải bằng dòng mới nhất của khách trong Parquet nguồn.
source = pd.read_parquet(d.CUSTOMER_FEATURES_PATH, storage_options=storage)
latest = source.sort_values(["event_timestamp", "created"]).groupby("customer_id").tail(1).set_index("customer_id")
customer_id = int(latest.index[0])
store.materialize(start_date=source["event_timestamp"].min().to_pydatetime() - timedelta(days=1), end_date=now,
                  feature_views=["customer_orders_90d"])
online = store.get_online_features(features=store.get_feature_service("agent_customer_context"),
                                   entity_rows=[{"customer_id": customer_id}]).to_dict()
checks["online_matches_source"] = (online["f_customer_total_orders_90d"][0]
                                   == int(latest.loc[customer_id, "f_customer_total_orders_90d"]))
report["customer_rows"] = len(latest)

# 2. Push ONLINE_AND_OFFLINE: online đọc được ngay, offline có thêm Parquet ở bucket feast-offline.
pushed = pd.DataFrame([{"customer_id": customer_id, "event_timestamp": now, "created": now, "views_1h": 7,
                        "add_to_cart_1h": 2, "checkouts_1h": 1, "distinct_products_1h": 5}])
store.push("clickstream_push", pushed, to=PushMode.ONLINE_AND_OFFLINE)
live = store.get_online_features(features=["customer_clickstream_live:views_1h"],
                                 entity_rows=[{"customer_id": customer_id}]).to_dict()
checks["push_online"] = live["views_1h"][0] == 7
offline = pd.read_parquet(d.clickstream_offline.path, storage_options=storage)
checks["push_offline"] = bool(((offline["customer_id"] == customer_id) & (offline["views_1h"] == 7)).any())

# 3. Spike vector: chunk 42 cộng nhiễu nhỏ phải tìm lại đúng chunk 42 ở vị trí đầu.
rng = np.random.default_rng(42)
vectors = rng.normal(size=(1000, d.EMBEDDING_DIM)).astype("float32")
vectors /= np.linalg.norm(vectors, axis=1, keepdims=True)
chunks = pd.DataFrame({
    "chunk_id": [f"spike{i:04d}" for i in range(1000)],
    "chunk_text": [f"đoạn thử {i}" for i in range(1000)],
    "doc_id": [f"doc{i // 10}" for i in range(1000)],
    "doc_type": "faq",
    "embedding": list(vectors),
    "event_timestamp": now - timedelta(minutes=5),
    "created": now - timedelta(minutes=5),
})
chunks.to_parquet(f"{d.document_chunks_source.path}spike.parquet", storage_options=storage, index=False)
store.materialize(start_date=now - timedelta(hours=1), end_date=now, feature_views=["document_chunks"])
query = vectors[42] + rng.normal(scale=0.01, size=d.EMBEDDING_DIM).astype("float32")
started = time.perf_counter()
hits = store.retrieve_online_documents_v2(
    features=["document_chunks:chunk_text", "document_chunks:embedding"], query=query.tolist(), top_k=5,
    distance_metric="cosine").to_dict()
report["vector_query_ms"] = round((time.perf_counter() - started) * 1000, 1)
report["top5"] = hits["chunk_id"]
checks["vector_top1"] = hits["chunk_id"][0] == "spike0042"

# 4. Đổi feat_version: bản đang phục vụ có mốc mới hơn bản hiện tại và một khách mà bản hiện tại không có.
fv = store.get_feature_view(materialize.NAME)
materialize.online(store, fv, "UPDATE {} SET event_ts = event_ts + interval '2 days', created_ts = created_ts - interval '1 day', "
                              "value = ''")
materialize.online(store, fv, "INSERT INTO {0} (entity_key, feature_name, value, event_ts, created_ts) "
                              "SELECT 'gone', feature_name, value, event_ts, created_ts FROM {0} LIMIT 1")
with tempfile.TemporaryDirectory() as tmp:
    path = os.path.join(tmp, "report.json")
    modes = []
    for _ in range(2):
        code = materialize.main(["--end", now.isoformat(), "--report", path])
        with open(path, encoding="utf-8") as f:
            modes.append((json.load(f)["mode"], code))
reloaded = store.get_online_features(features=["customer_orders_90d:f_customer_total_orders_90d"],
                                     entity_rows=[{"customer_id": customer_id}]).to_dict()
checks["other_version_replaced"] = (modes == [("reload", 0), ("up_to_date", 0)] and
                                    reloaded["f_customer_total_orders_90d"] == online["f_customer_total_orders_90d"])
report["reload_modes"] = modes

report.update(checks=checks, passed=all(checks.values()))
print(json.dumps(report, ensure_ascii=False, default=str))
sys.exit(0 if report["passed"] else 1)
