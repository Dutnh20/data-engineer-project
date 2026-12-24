# Pipeline RAG (T18, R09) và governance trên DataHub (T21, R10)

## Tóm tắt kết quả

| Hạng mục | Kết quả | Bằng chứng |
|---|---|---|
| DAG `edai_rag_pipeline` trên Airflow local | Run 2026-12-14 thành công, 5 task trong 2 phút 50 giây (CPU) | [evidence/rag_report_v1.json](evidence/rag_report_v1.json) |
| Corpus v1 → chunk | 210 tài liệu → 444 chunk (cửa sổ 256 token, overlap 32) | `rag_report.json`: `documents`, `chunks` |
| Feast offline = online | 444 = 444 (pgvector, cosine) | check `online_rows_equal_offline` |
| Truy xuất | 50/50 câu golden có tài liệu nguồn trong top-5 (recall@5 = 1,0) | `golden_recall_at_5`, `golden_misses` rỗng |
| Chạy lại | Idempotent: run Airflow là lần chạy thứ hai, ghi 444, xóa 0, online vẫn 444 | Log task `write_online`: `{"written": 444, "deleted_feature_rows": 0}` |
| Dọn chunk cũ | Cài thử một chunk có timestamp cũ rồi chạy `write-online`: chunk đó bị xóa, online về 444 | `deleted_feature_rows: 4` (4 feature của chunk đó) |
| Test | 17 test chunking (EP/BVA 255/256/257/480/481 token, Hypothesis), 10 test DAG | Mục 4 |

Lineage, schema, owner, tag, glossary và assertion trên DataHub (T21): xem mục 5.

## 1. Luồng

```text
s3://rag-raw/<v>/ (T16: docs/*.md, manifest.json, golden_qa.jsonl, _READY.json)
  └─ feast_apply   feast apply + init_offline.py (idempotent)
  └─ chunk         kiểm _READY + SHA256 từng file → làm sạch Markdown (NFC, gộp dòng) → cửa sổ token của tokenizer e5
                   → /data/rag/<v>/chunks.parquet
  └─ embed         "passage: " + chunk, multilingual-e5-small, chuẩn hóa L2 (384 chiều)
                   → s3://feast-offline/document_chunks/corpus_version=<v>/chunks.parquet
  └─ write_online  FeatureStore.write_to_online_store("document_chunks") → PostgreSQL + pgvector
                   → xóa dòng online có event_ts cũ hơn lần chạy này (chunk đã bỏ, version cũ)
  └─ validate      9 kiểm tra → /data/rag/<v>/rag_report.json; sai thì task fail
  └─ emit_datahub  (trigger_rule all_done) lineage + assertion của report lên DataHub; fail theo validate (mục 5)
```

Code: [pipelines/rag/](../../pipelines/rag/), DAG: [airflow/dags/edai_rag_pipeline.py](../../airflow/dags/edai_rag_pipeline.py),
định nghĩa Feast: [feature_repo/definitions.py](../../feature_repo/definitions.py).

## 2. Quyết định

- **Chunk theo mục.** Mỗi mục `##` được chia riêng, và chunk mở đầu bằng `tiêu đề - mục` (ví dụ "Chính sách giao hàng khu vực Ha Noi - Phí giao hàng"),
  nên một chunk được truy xuất riêng vẫn đủ ngữ cảnh. Cửa sổ đếm bằng tokenizer của chính model embedding, để chunk không vượt giới hạn model.
- **`chunk_id = sha256([corpus_version, doc_id, chunk_index])[:16]`.** Chạy lại cùng version ra cùng id, nên ghi lại là ghi đè.
  Feast chỉ ghi đè khi `event_ts` mới hơn, và mọi chunk của một lần chạy cùng `event_timestamp`; vì vậy sau khi ghi,
  dòng nào cũ hơn lần chạy này là chunk đã bỏ và bị xóa. Feast không có API xóa entity, nên bước này dùng SQL trên bảng online
  `edai_document_chunks` (tên lấy từ `compute_table_id` của Feast). Check `online_rows_equal_offline` bắt lỗi nếu Feast đổi cấu trúc bảng.
- **Ghi online bằng `write_to_online_store`, không materialize.** Không phải đọc lại cả thư mục offline bằng Dask;
  bản offline vẫn được ghi trước, làm nguồn cho lineage và tái lập.
- **Schema offline cố định** (`SCHEMA` trong [tasks.py](../../pipelines/rag/tasks.py)): `embedding list<float32>`, timestamp `us, UTC`.
  Dask đọc cả thư mục theo một schema; file lệch kiểu (double, ns) làm materialize lỗi (đã gặp khi thử).
- **Model đóng trong image**, chốt commit Hugging Face `614241f6…` và torch 2.15.0 CPU: task không cần mạng,
  mọi lần chạy và `rag-mcp` (T37) dùng đúng một bản model. Cột `embedding_model` ghi `tên@commit`.
- **Ngưỡng recall@5 ≥ 0,9** cho golden set: lần chạy đầu đạt 1,0; ngưỡng chừa chỗ cho câu hỏi mới mà không che một lần index hỏng
  (index hỏng cho recall gần 0).

## 3. Chạy local

```bash
docker build -t edai/feature-repo:dev feature_repo
docker build -t edai/rag-tasks:dev -f pipelines/rag/Dockerfile pipelines
docker compose -f compose.yaml -f compose.feast.yaml up -d feast-pg          # PostgreSQL + pgvector, FEAST_PG_PASSWORD trong .env
docker compose -f compose.yaml -f compose.airflow.yaml --profile airflow up -d airflow
docker exec edai-synthetic-airflow-1 airflow dags trigger edai_rag_pipeline  # hoặc Trigger trên UI, đổi corpus_version
```

Corpus phải có sẵn trên MinIO (T16): `python -m edai_generator rag-corpus --out output/rag_corpus/v1` rồi
`python -m edai_generator rag-upload --out output/rag_corpus/v1`.

## 4. Test

```bash
# Chunking + governance (cần pytest + hypothesis, cài tạm vào image)
docker run --rm -v "$PWD:/src:ro" -w /src -e PYTHONPATH=/src:/repo --entrypoint sh edai/rag-tasks:dev \
  -c 'pip install -q --user pytest hypothesis && python -m pytest -q -p no:cacheprovider tests/test_rag_chunk.py tests/test_rag_governance.py'
# DAG (container Airflow tạm, DB SQLite)
docker run --rm -v "$PWD/airflow/dags:/opt/airflow/dags:ro" -v "$PWD/tests_airflow:/t:ro" --entrypoint bash \
  edai-airflow-lab:2.10.5 -c 'airflow db migrate >/dev/null && python /t/test_dags.py'
```

## 5. Governance trên DataHub (T21, R10)

Run `manual__t21_1` ngày 16/12/2026: 6/6 task thành công, `emit_datahub` gửi 81 aspect. Đọc lại bằng GraphQL thì cả
8 kiểm tra đều đạt ([bằng chứng](evidence/datahub_rag_governance_v1.json)).

| Nội dung | Trên DataHub |
|---|---|
| Lineage RAG | `s3 rag-raw/documents` → task `embed` → `s3 feast-offline/document_chunks` → task `write_online` → `feast edai.document_chunks` |
| Lineage feature store | `gold/feat_customer_orders_90d` (dataset EDAI-1) → `edai.customer_orders_90d`; Kafka `edai.clickstream` → job Spark `clickstream_feature_push` (T20) → `feast-offline/clickstream_features` → `edai.customer_clickstream_live` |
| Nối với EDAI-1 | Truy ngược `edai.customer_orders_90d` qua 6 bậc ra 22 dataset: gold, silver, bronze, source-department |
| Schema | Feature view: join key + feature (kiểu Feast). Chunk: schema Parquet cố định. Corpus: các trường của manifest |
| Assertion | 9 check của `rag_report.json` (tiền tố `validate:`) kèm runId Airflow: 6 trên bảng chunk, 3 (`online_*`, `golden_*`) trên feature view |
| Owner, tag, glossary | Owner nhóm `data-platform` trên cả 7 dataset; tag `rag`, `feature-store`, `stream`, `synthetic`; term `Customer` trên cột `customer_id` |
| Pipeline | DataFlow `airflow edai_rag_pipeline` (có link sang Airflow UI), 4 DataJob nối theo thứ tự task; DataFlow `spark edai_stream_features_push` |

**Cách làm** ([pipelines/rag/governance.py](../../pipelines/rag/governance.py)) giống EDAI-1
([docs/data_governance.md](../data_governance.md)):
- URN dataset S3 là tên logic không gắn version. Nhờ vậy `gold/feat_customer_orders_90d` trùng đúng entity EDAI-1 đã
  đưa lên, và lineage nối liền tới tận nguồn.
- URN của assertion cố định theo tên check, nên mỗi lần chạy thêm một điểm vào lịch sử của cùng assertion.
- Feature view được mô hình hóa là dataset platform `feast`, đúng như plan 05 §6. Dataset có tab Quality để gắn
  assertion, và cách này không cần cài thêm plugin ingest Feast của DataHub (plugin đó chưa thử với Feast 0.69).
- Lineage của feature view đọc từ registry Feast (`list_feature_views`), nên thêm feature view mới thì tự có lineage tới
  nguồn offline. Job đẩy vào push source khai báo trong `PUSH_JOBS`.

**Hành vi của task `emit_datahub`:**
- Variable `edai_datahub_gms` trống thì bỏ qua, pipeline chạy như cũ.
- Chạy cả khi `validate` lỗi (`trigger_rule="all_done"`), để assertion FAILURE vẫn lên DataHub. Sau đó task trả lỗi
  theo `passed` của report, nên DAG không xanh nhầm.
- Từ chối `rag_report.json` của lần chạy khác (so `run_id`), để không gửi kết quả cũ khi `validate` chết giữa chừng.
- GMS lỗi thì task fail.

**Chạy:** bật DataHub như [docs/data_governance.md](../data_governance.md) (khoảng 4 GB RAM; tạm dừng `stream-push`,
`feast-server`, `kafka` nếu Docker chỉ có 8 GB). Sau đó:

```bash
docker exec edai-synthetic-airflow-1 airflow variables set edai_datahub_gms http://datahub-gms:8080
docker exec edai-synthetic-airflow-1 airflow dags trigger edai_rag_pipeline
```

Variable đặt bằng lệnh sẽ mất khi tạo lại container Airflow. Để giữ lâu dài, đặt `EDAI_DATAHUB_GMS` trong `.env`.

**Test:** `tests/test_rag_governance.py` (20 ca, không cần GMS) kiểm:
- chuỗi lineage RAG và lineage của từng feature view (gồm URN trùng dataset EDAI-1);
- thứ tự DataJob;
- mỗi check thành một assertion với đúng kết quả và đúng dataset;
- owner, tag và glossary term;
- ánh xạ kiểu Arrow/Feast sang DataHub, và cách bỏ version khỏi đường dẫn;
- hành vi bỏ qua khi không có GMS, và từ chối report của lần chạy khác.

**Chưa làm:**
- Ảnh chụp UI DataHub (lineage, Quality) cho bài nộp.
- Assertion cho materialize (T19) và job stream (T20): hai job này chưa có bước validate riêng.
- Lineage cấp cột.
