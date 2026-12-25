# Plan / Roadmap dự án EDAI (cả 3 sheet rubric)

Cập nhật: 25/12/2026. Rubric gốc: [rubric_raw.txt](rubric_raw.txt).

## Bối cảnh

Repo `data-engineer-project` là đồ án EDAI K11 – DE, domain thương mại điện tử (điện tử/thời trang/gia dụng, dữ liệu tự sinh bằng Python).

| Sheet rubric | Trạng thái | Xem ở |
|---|---|---|
| **edai-1** (mini-coursework, 100đ) | Xong 14/12/2026, đã chạy thật trên Docker Desktop, kể cả bộ 100 GB (validator 41/41) | [Giai đoạn 1](#giai-đoạn-1-hoàn-tất-edai-1-100đ), [validation_status.md](validation_status.md) |
| **edai-2** (100đ) | Xong 24/12/2026: 66/66 task đã kiểm chứng | [Giai đoạn 3](#giai-đoạn-3-edai-2-100đ), [AUTONOMOUS_EXECUTION_STATUS.md](AUTONOMOUS_EXECUTION_STATUS.md) |
| **final coursework** (100đ) | Xong 25/12/2026: 53đ nhờ phần chung với edai-2, 47đ làm riêng, đều đã chạy thật | [Giai đoạn 2](#giai-đoạn-2-final-coursework-100đ) |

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

Rà từng mục ngày 25/12/2026 với code và bằng chứng đang có. `F` là số thứ tự của mục trong sheet (58 mục, F01 không có điểm).
Bài toán ML: **khách có mua lại trong 7 ngày tới không** (`customer_id`, `label`), feature từ `feat_customer_orders_90d`.

### 2.1 Đã đạt nhờ phần chung với edai-2 (53đ)

| Mục | Điểm | Bằng chứng |
|---|---|---|
| F03, F04 Web API async, Helm rolling update và tự rollback | 4 | [mcp_services.md](edai2/mcp_services.md) mục 6 |
| F10–F14 Coverage, EP/BVA, mutmut, hypothesis + crosshair, Locust | 10 | [mcp_services.md](edai2/mcp_services.md) mục 5, 7, 9; [locust_sla.html](edai2/evidence/locust_sla.html) |
| F18–F20 Materialize tăng dần, streaming push vào offline và online store | 4 | [feature_store.md](edai2/feature_store.md) |
| F23, F25 Pipeline huấn luyện trên KFP, model registry MLflow | 4 | [ml_platform.md](edai2/ml_platform.md) mục 3, 4 |
| F27, F28, F32, F33, F35, F36 CI/CD materialize, training, Web API, KServe, hai job streaming | 9 | [cicd.md](edai2/cicd.md) mục 4–7 |
| F37–F40, F42 Grafana, Kibana, Jaeger, Web API sau NGINX; domain và HTTPS | 9 | [infrastructure.md](edai2/infrastructure.md) mục 6, [public_domain_v1.txt](edai2/evidence/public_domain_v1.txt) |
| F43, F44 Terraform, Ansible | 4 | [aws_terraform_v1.txt](edai2/evidence/aws_terraform_v1.txt), [aws_ops_vm_v1.txt](edai2/evidence/aws_ops_vm_v1.txt) |
| F45–F48 Metric của API, tài nguyên, log, trace | 8 | [observability.md](edai2/observability.md) |
| F53 Vault | 1 | [security.md](edai2/security.md) mục 1 |

### 2.2 Phần làm riêng cho sheet này (47đ)

✅ = có code, test và đã chạy thật. Bằng chứng nằm trong [final/evidence/](final/evidence/).

| Task | Mục rubric | Điểm | Trạng thái | Kết quả |
|---|---|---|---|---|
| C01 | F15, F16 Drift sinh bằng cấu hình; F17 bảng label 2 cột | 6 | ✅ | Khối `drift` trong config của generator; lệnh `labels` ghi `customer_id, label` cho 34 mốc thời gian: [data_drift.md](final/data_drift.md) |
| C02 | F22 Notebook | 2 | ✅ | Feast offline store → label → chia → train → đánh giá → `.joblib`: [ml_training.md](final/ml_training.md) mục 1 |
| C03 | F05–F07 Web API phát hiện drift theo thời gian thực | 6 | ✅ | `services/drift-api`, PSI so với phân phối lúc train: [web_api.md](final/web_api.md) |
| C04 | F02 REST lấy feature theo ID rồi gọi model; F41 basic auth + rate limit | 4 | ✅ | `GET /v1/customers/{id}/purchase-propensity` ở `ml-mcp`, sau NGINX: [web_api.md](final/web_api.md) |
| C05 | F08, F09 Autoscale hai Web API theo request | 4 | ✅ | KEDA: 2 → 3 và 2 → 5 pod rồi về 2: [web_api.md](final/web_api.md) mục 4 |
| C06 | F24 Distributed training; F26 version data tăng dần | 4 | ✅ | TrainJob 2 node; DVC tải lên 14/35 object, chạy lại là 0: [ml_training.md](final/ml_training.md) |
| C07 | F49 DAG drift → PushGateway → Grafana; F50 gọi Kubeflow API train lại | 2 | ✅ | DAG `edai_drift`: [drift_retrain.md](final/drift_retrain.md) |
| C08 | F29–F31 CI/CD DP1, DP2, DP3; F34 CI/CD drift API với Knative Eventing | 7 | ✅ | Bốn job Jenkins xanh, rollback đã thử: [cicd.md](final/cicd.md) |
| C09 | F51, F52 A/B hai InferenceService và dashboard; F54 service mesh | 3 | ✅ | Istio ambient, 6/6 ca phân quyền đúng; A/B 80/20 trong Jenkins: [mesh_ab.md](final/mesh_ab.md) |
| C10 | F21 Lý do chọn TTL; F55 design pattern; F56 low-level ML design | 5 | ✅ | [feature_store.md](edai2/feature_store.md) mục 6, [design.md](final/design.md) |
| C11 | F57, F58 Hai ý tưởng mới | 4 | ✅ | TreeSHAP cho từng khách; Schemathesis: [novel_ideas.md](final/novel_ideas.md) |
| C12 | F01 README, sơ đồ, docstring cho phần mới | — | ✅ | [README](../README.md#final-vòng-đời-của-model); `scripts/check_docs.py` đạt |

---|---|---|---|---|
| C01 | F15, F16 Drift sinh bằng cấu hình; F17 bảng label 2 cột | 6 | ❌ | Khối `drift` trong config của generator; lệnh `labels` ghi bảng `customer_id, label` cho từng mốc thời gian |
| C02 | F22 Notebook | 2 | ❌ | Feast offline store → ghép bảng label → chia → train → đánh giá → lưu `.joblib` |
| C03 | F05–F07 Web API phát hiện drift theo thời gian thực | 6 | ❌ | `services/drift-api` trên khung `edai_service` và chart có sẵn; PSI so với phân bố lúc train |
| C04 | F02 REST lấy feature theo ID rồi gọi model; F41 basic auth + rate limit | 4 | 🟡 | Hiện có qua MCP tool và API key; thêm REST vào `ml-mcp` và policy ở NGINX |
| C05 | F08, F09 Autoscale hai Web API theo request | 4 | ❌ | KEDA ScaledObject trong chart chung |
| C06 | F24 Distributed training; F26 version data tăng dần | 4 | ❌ | XGBoost + Kubeflow Trainer; DVC trên MinIO (KFP hiện lưu nguyên bản mỗi lần train) |
| C07 | F49 DAG drift → PushGateway → Grafana; F50 gọi Kubeflow API train lại | 2 | ❌ | DAG `edai_drift` |
| C08 | F29–F31 CI/CD DP1, DP2, DP3; F34 CI/CD drift API với Knative Eventing | 7 | ❌ | Một Jenkinsfile chung cho ba DP; KServe logger → Knative broker → `drift-api` |
| C09 | F51, F52 A/B hai InferenceService và dashboard; F54 service mesh | 3 | ❌ | Mesh chia trọng số và phân quyền giữa các service |
| C10 | F21 Lý do chọn TTL; F55 design pattern; F56 low-level ML design | 5 | 🟡 | TTL đã đặt cho cả ba feature view nhưng lý do mới nằm trong comment; chưa có tài liệu cho F55, F56 |
| C11 | F57, F58 Hai ý tưởng mới | 4 | ❌ | Chọn khi làm tới; không nộp lại ý tưởng của edai-1 và edai-2 |
| C12 | F01 README, sơ đồ, docstring cho phần mới | — | ❌ | Làm sau cùng |

Phụ thuộc: C01 → C02 → C06; C01 → C03 → C05, C07, C08; C04 → C09. C10 không cần chạy cluster.

---

## Giai đoạn 3: edai-2 (100đ)

Xong 24/12/2026. Trạng thái từng task ở [AUTONOMOUS_EXECUTION_STATUS.md](AUTONOMOUS_EXECUTION_STATUS.md); mỗi dòng rubric nối với code,
test và bằng chứng ở [ma trận truy vết](plan/16-requirement-traceability-matrix.md).

---

## Quy ước chung (áp dụng mọi giai đoạn)

- Mỗi phần lớn một file trong `docs/` (ví dụ `data_governance.md`, `feature_store.md`, `IaC.md`, `security.md`, `observability.md`); README chỉ tóm tắt và link.
- Ảnh đặt trong `docs/images/<chủ đề>/`, luôn có chú thích "ảnh này chứng minh điều gì".
- Diagram tổng thể: mỗi khối là deployable unit, mũi tên theo chiều dữ liệu, đánh số theo từng flow, hạn chế nét đứt.
- Docstring đầu file + mỗi hàm/class.
- Không đưa số đo chưa chạy thật vào doc; `docs/validation_status.md` luôn tách "đã chạy" và "chưa chạy".
- Secret nằm trong Airflow Connections, Jenkins credentials hoặc Vault, không nằm trong code.
