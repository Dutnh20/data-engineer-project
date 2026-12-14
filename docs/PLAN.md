# Plan / Roadmap dự án EDAI (cả 3 sheet rubric)

Cập nhật: 09/12/2026. Rubric gốc: [rubric_raw.txt](rubric_raw.txt).

## Bối cảnh

Repo `data-engineer-project` là đồ án EDAI K11 – DE, domain thương mại điện tử (điện tử/thời trang/gia dụng, dữ liệu tự sinh bằng Python).
Đến 09/12/2026, sheet **edai-1 (mini-coursework)** đã có code và đã chạy thật trên Docker Desktop (Windows) cho mọi hạng mục, kèm ảnh
minh chứng trong từng doc ([validation_status.md](validation_status.md)). Còn:
- Bộ **100GB** đã sinh và validate xong ngày 14/12 (41/41 kiểm tra đạt), `data_characteristics.md` dùng số của bộ này.
- Một số ảnh phụ không bắt buộc (xem cột "Việc còn lại").
- Sheet **final coursework** và **edai-2** chưa bắt đầu.

Mục tiêu của file này: một roadmap duy nhất cho cả dự án; biết rõ cái gì đã xong, cái gì còn thiếu, làm theo thứ tự nào, và bằng chứng nào cần nộp.

Ký hiệu trạng thái: ✅ có code + test · 🟡 có code, thiếu chạy thật/bằng chứng · ❌ chưa làm.

---

## Giai đoạn 1: Hoàn tất edai-1 (100đ)

### 1.1 Bảng trạng thái

| Hạng mục rubric | Điểm | Code hiện có | TT | Việc còn lại |
|---|---|---|---|---|
| Docker + multistage | 5 | `Dockerfile`, `Dockerfile.baseline`, `infra/*/Dockerfile`, [`docs/docker_optimization.md`](docker_optimization.md) |✅  | Xong 08/12: baseline 1,73 GiB → tối ưu 509 MiB (−70,56%), `evidence/image_sizes.csv` và ảnh trong doc |
| Generator: skew, schema evo, dup 2%, lưu MinIO | 8 | `edai_generator/*`, `configs/full_100gb.json`, `storage.py` | ✅ | Xong 14/12: 100,015 GB (618,3 triệu đơn, 18.589 file), validator DuckDB 41/41 đạt (`evidence/full_100gb_validation.json`); [`docs/data_characteristics.md`](data_characteristics.md) sinh lại từ bộ 100 GB. Bản 100 GB không upload MinIO vì ổ thiếu chỗ; upload đã chứng minh bằng `smoke`/`ml_history` (xem [`large_data.md`](large_data.md)) |
| Generator: late arrival, dup 1,5% | 4 | `streaming.py`, [`docs/pipeline_05_stream.md`](pipeline_05_stream.md) | ✅ | Xong 14/12: ACK Kafka 14.042 + 2.302 (`evidence/kafka_delivery_report.json`); DP4 bỏ 34 callback trùng, clickstream trễ tối đa 599 s không mất event, watermark 1 phút làm mất 434 event; 2 ảnh Structured Streaming |
| Spark baseline + skew | 5 | `spark_jobs/bench_offline.py`, [`docs/spark_optimization.md`](spark_optimization.md) | ✅ | Số đo xong 09/12 trên `ml_gold_v1` (baseline 6,57 s → broadcast 1,18 s, cùng checksum). 6 ảnh Spark UI trong doc (stage skew, AQE coalesce, plan broadcast, salting) |
| Spark schema evo + dup | 6 | `silver_transforms.py`, `scripts/demo_schema_evolution.py`, `scripts/demo_duplicates.py`, [`docs/spark_offline_problems.md`](spark_offline_problems.md) | ✅ | Xong 14/12 trên `ml_history`: đọc `default` mất `failure_reason` (22.820 lý do), DP2 bỏ 10.208 dòng trùng (thừa 162.165.546.000 VND); 6 ảnh plan trên History Server |
| Spark tích hợp pipeline | 2 | `airflow/dags/*` | ✅ | Xong 08/12: ảnh Graph DP1–DP3 xanh trong [`pipeline_04_airflow.md`](pipeline_04_airflow.md) |
| Flink baseline, late, dedup, window | 10 | `flink_jobs/01..02c*.sql`, `scripts/summarize_flink.py`, [`docs/pipeline_07_flink.md`](pipeline_07_flink.md) | ✅ | Xong 09/12: bảng số baseline/tối ưu + 8 ảnh (Completed Jobs, operator graph, watermark trong Detail nút nguồn, diff CSV từng cửa sổ). Tab Watermarks/Checkpoints trống vì job bounded xong trước checkpoint 5 s |
| Lakehouse (compaction/partition) | 3 | `spark_jobs/lakehouse_compact.py`, [`docs/data_storage.md`](data_storage.md) | ✅ | Xong 09/12 trên `ml_gold_v1`: 200 → 1 file, quét toàn bảng 1,321 → 0,183 s, cùng kết quả |
| Warehouse indexing | 3 | `warehouse_sql/*.sql`, `export_warehouse.py`, `compose.warehouse.yaml` | ✅ | Xong 05/12 trên bộ smoke: 4 truy vấn Seq Scan → Index Scan / Index Only Scan. Có thể đo lại trên `ml_history` |
| DP1/DP2/DP3 ingest + validate | 12 | `edai_dp1/2/3*.py`, `edai_common.py`, `spark_jobs/validate_zone.py` | ✅ | Xong 08/12: chuỗi DP1 → DP3 chạy thật, 8 ảnh (DAGs, Graph, DAG Runs, Connections, Variables, log validate) |
| **DataHub lineage + validation (DP1/2/3)** | 12 | `compose.datahub.yaml`, `spark_jobs/datahub_emit.py`, [`docs/data_governance.md`](data_governance.md) | ✅ | Xong 09/12: 28 dataset, 8 DataJob, 228 assertion; 6 ảnh UI (datasets, lineage nguồn → feature, pipeline, assertions, schema SCD2/feat). Chưa có ảnh assertion FAILURE |
| Schema design (ERD từng zone, SCD2, feat_, naming) | 10 | [`docs/schema_design.md`](schema_design.md), `gold_transforms.py`, `feat_customer_orders.py` | ✅ | Xong 08/12: ERD Gold từ DBeaver (PK/FK thật), ảnh SCD2 `dim_customer`, ảnh bảng từng zone trên Silo; schema `feat_` ở DataHub (ảnh 6). Bronze/Silver chỉ có ảnh bảng, không có ERD riêng vì không có quan hệ khóa |
| **Novel ideas ×2** | 20 | `spark_jobs/lakehouse_iceberg.py`, `dbt/`, [`docs/novel_ideas.md`](novel_ideas.md) | ✅ | Xong 09/12: Iceberg (10/10 kiểm tra, 3.480 → 348 file) và dbt (PASS=30), 3 ảnh trong doc |
| README/docstring/diagram | (bắt buộc) | `README.md` | ✅ | Xong 09/12: sơ đồ deployable unit, đánh số theo luồng (batch B1–B14, streaming S1–S6, hai màu), chỉ nét đứt cho event log; thêm DataHub, dbt, Iceberg; bảng tóm tắt kết quả; mọi file Python có docstring đầu file và docstring hàm (trừ `__init__` của `gold_transforms.py` và `main` của `infra/spark/fetch_jars.py`) |

### 1.2 DataHub (mới)

- Thêm `compose.datahub.yaml` (DataHub quickstart: GMS, frontend, Kafka/ES/MySQL riêng hoặc dùng lại Kafka hiện có) + `docs/data_governance.md`.
- Lineage pipeline ↔ bảng: dùng plugin `acryl-datahub-airflow-plugin` trong `infra/airflow/Dockerfile`; khai báo `inlets/outlets` cho task trong `edai_common.py` (`spark_task`, `validate_task`) để DataHub hiển thị DAG → bảng `raw_*` / `stg_*` / `dim_*`, `fact_*`, `agg_*` / `feat_*`.
- Dataset metadata: ingest recipe S3/MinIO (`datahub/recipes/s3_*.yml`) + PostgreSQL warehouse.
- Data validation: đẩy kết quả `validate_zone.py` (JSON `ok: true/false`) thành **Assertions** qua DataHub Python emitter (module mới `spark_jobs/datahub_emit.py`, gọi ở cuối task validate).
- Bằng chứng: ảnh bảng trên DataHub, ảnh lineage DP1/DP2/DP3, tab Validation/Assertions.

### 1.3 Novel ideas (đề xuất, mỗi ý 10đ)

1. **Apache Iceberg cho Silver/Gold** (REST catalog hoặc Nessie trên MinIO): `MERGE INTO` cho SCD2, time travel, `rewrite_data_files` thay compaction thủ công. Proof: so sánh số file/thời gian, query `VERSION AS OF`.
2. **OpenLineage tự động + Great Expectations/Soda**: Spark OpenLineage listener gửi lineage cấp cột lên DataHub, kiểm tra chất lượng bằng GX suite thay cho check tay. Proof: ảnh lineage cấp cột, data docs GX.

(Có thể thay bằng Airbyte ingest hoặc Delta Lake z-order nếu muốn.)

### 1.4 Thứ tự chạy edai-1 (trên máy Windows có Docker)

1. Build image → đo kích thước.
2. Smoke end-to-end: generator → MinIO → DP1 → DP2 → DP3 qua Airflow → validate → warehouse.
3. Kafka produce → Flink baseline/tối ưu → DP4 Spark Streaming.
4. Sinh 100GB → benchmark Spark/lakehouse trên dữ liệu lớn → ảnh Spark UI.
5. Dựng DataHub, gắn lineage + assertions, chạy lại 3 DAG.
6. Novel ideas.
7. Chèn ảnh có chú thích vào từng doc (`docs/images/<chủ đề>/`), cập nhật `validation_status.md`, `rubric_mapping.md`.

---

## Giai đoạn 2: Final coursework (100đ)

Hạ tầng chung: Kubernetes (GKE qua Terraform; dev local bằng kind/minikube), Helm, Jenkins, NGINX Ingress.
Bài toán ML đề xuất: **dự đoán khách mua lại trong 30 ngày** (`customer_id`, `label`), dùng `feat_customer_orders_90d` + feature streaming từ clickstream.

| Workstream | Hạng mục rubric (điểm) | Thư mục đề xuất |
|---|---|---|
| Generator mở rộng | Data drift qua config (4), bảng label `customer_id,label` (2) | `edai_generator/drift.py`, `configs/drift_*.json` |
| Feature store | Feast offline (MinIO/Parquet) + online (Redis); Airflow materialize incremental (2); job stream → offline (1) & online (1); TTL từng feature view (2) | `feature_repo/`, `airflow/dags/edai_materialize.py`, `stream_jobs/` |
| ML | Notebook load qua Feast + join label, split, train, eval, save `.joblib` (2) | `ml/notebooks/` |
| ML pipeline | Kubeflow Pipelines cùng số bước notebook (2), distributed training XGBoost/Ray (2) | `ml/pipelines/` |
| Versioning | MLflow model registry (2), data versioning incremental bằng DVC/lakeFS (2) | `ml/`, `infra/mlflow/` |
| Web API kéo dữ liệu | FastAPI + pydantic + healthcheck (2), async (2), Helm + rolling update + `--atomic` (2) | `services/feature_api/`, `helm/feature-api/` |
| Drift detection API | Tương tự (6) | `services/drift_api/`, `helm/drift-api/` |
| Autoscale | KEDA cho 2 API (4) | `helm/*/keda.yaml` |
| Testing | Coverage > 90% (2), EP/BVA parametrize (2), mutmut > 80% chỉ trên code thay đổi (2), hypothesis + crosshair (2), Locust HTML (2) | `services/*/tests/`, `loadtest/` |
| CI/CD (Jenkins) | Materialize, training, DP1–3 (10); API kéo model tag production (2); KServe (1); drift API + Knative Eventing (1); 2 stream job (2) | `jenkins/*.Jenkinsfile` |
| Gateway | NGINX Ingress cho Grafana, Kibana, Jaeger, Feature API (8); basic auth + rate limit (2); domain + HTTPS cert-manager (1) | `helm/ingress/` |
| IaC | Terraform GKE theo thư mục từng service (2); Ansible roles (2) | `infra/terraform/`, `infra/ansible/roles/` |
| Observability | API metrics (2); Prometheus+Grafana (2); logs ELK (2); traces Jaeger/OTel (2); Airflow drift pipeline → PushGateway (1); trigger retrain gọi Kubeflow API (1) | `infra/observability/`, `airflow/dags/edai_drift.py` |
| A/B testing | KServe traffic split 2 version (1) + dashboard (1) | `helm/kserve/` |
| Security | Vault (1), service mesh Istio/Linkerd mTLS + AuthorizationPolicy (1) | `infra/vault/`, `infra/mesh/` |
| Repo design | Design pattern (2), 5 key class low-level ML design (1) | `docs/ml_low_level_design.md` |
| Novel ×2 | 4 | |

Thứ tự: IaC + k8s cơ bản → Feast + label + drift generator → notebook → KFP + MLflow → Feature API + test → KServe → CI/CD → gateway/observability → autoscale, A/B, security.

---

## Giai đoạn 3: edai-2 (100đ)

Dùng lại k8s, Feast, KFP, MLflow, KServe, Jenkins, NGINX từ giai đoạn 2.

| Workstream | Hạng mục rubric |
|---|---|
| LLM platform | Deploy inference platform theo hướng dẫn khóa học (vLLM/KServe), custom model, agentgateway + policy, benchmark và tối ưu |
| Global model config + agent registry | Config dùng chung cho agent qua agentgateway; deploy registry + ảnh UI |
| RAG pipeline | Airflow: text (mô tả sản phẩm/chính sách đổi trả tự sinh) → chunk → embedding → Feast; lineage DataHub + governance như edai-1 |
| Feature store | Materialize offline → online, stream job vào offline & online (dùng lại giai đoạn 2) |
| Training + KServe | KFP ≥ 4 bước, MLflow tag `latest`/`production`, KServe model-inside-image |
| MCP tool + Agent | FastAPI/pydantic/async MCP tool kéo user feature + chunk, Helm rolling + auto fallback; Agent multi-replica + autoscale, sandbox, publish registry |
| Agent thứ 2 | Online feature + tool gọi KServe + tool RAG (8đ) |
| MCP Gateway / A2A Gateway | agentgateway làm entrypoint + security/policy |
| Coordinator Agent | Multi-replica, autoscale, publish registry, ảnh KAgent UI |
| Warm-up / Agent fleet | Setup Substrate, chứng minh nhiều agent với ít worker |
| Testing | Coverage, EP/BVA, mutmut, hypothesis, Locust (dùng lại khung giai đoạn 2) |
| CI/CD | RAG pipeline, MCP server + agent (system prompt từ Langfuse), coordinator, stream jobs |
| Gateway | NGINX cho Grafana/Kibana/Jaeger/agent test UI/registry UI, basic auth, HTTPS |
| IaC + Observability | Terraform + Ansible, API telemetry |

Thư mục đề xuất: `llm/`, `rag/`, `agents/`, `mcp_servers/`, `helm/agents/`.

---

## Quy ước chung (áp dụng mọi giai đoạn)

- Mỗi phần lớn một file trong `docs/` (ví dụ `data_governance.md`, `feature_store.md`, `IaC.md`, `security.md`, `observability.md`); README chỉ tóm tắt và link.
- Ảnh đặt trong `docs/images/<chủ đề>/`, luôn có chú thích "ảnh này chứng minh điều gì".
- Diagram tổng thể: mỗi khối là deployable unit, mũi tên theo chiều dữ liệu, đánh số theo từng flow, hạn chế nét đứt.
- Docstring đầu file + mỗi hàm/class.
- Không đưa số đo chưa chạy thật vào doc; `docs/validation_status.md` luôn tách "đã chạy" và "chưa chạy".
- Secret nằm trong Airflow Connections, Jenkins credentials hoặc Vault, không nằm trong code.
