# EDAI K11 — Nền tảng dữ liệu cho một cửa hàng thương mại điện tử

**Ứng viên phát hành 31/12/2026.** Xem [kiểm thử phục hồi, cấu hình phân quyền và điều kiện triển khai](docs/production_rc.md).
Hiện đã kiểm tra trên một máy Docker. Chưa triển khai production.

Đồ án Data Engineering gồm ba phần trên cùng một cửa hàng giả lập:

- **EDAI-1** (rubric `edai-1`, [rubric gốc](docs/rubric_raw.txt)): mọi bản ghi do Python tự sinh (không tải Kaggle, không cào
  web), rồi đi qua pipeline batch và streaming để thành Bronze → Silver → Gold, feature table, kho dữ liệu PostgreSQL và
  catalog DataHub.
- **EDAI-2** (rubric `edai-2`, [phân tích yêu cầu](docs/plan/01-requirement-analysis.md)): feature store, RAG, huấn luyện và
  phục vụ model, LLM tự host có LoRA, MCP server, ba agent sau các gateway, CI/CD, observability và hạ tầng dạng code. Xem
  mục [EDAI-2](#edai-2-llm-agent-và-mlops).
- **Final** (rubric `final coursework`, [từng mục](docs/PLAN.md#giai-đoạn-2-final-coursework-100đ)): vòng đời của một model trong vận hành.
  Phát hiện dữ liệu đã đổi, tự train lại, thử A/B rồi mới thay model, kiểm quyền gọi giữa các service. Xem mục
  [Final](#final-vòng-đời-của-model).

- **Bắt đầu tại [Plan_project.md](Plan_project.md)**, rồi làm theo mục [Chạy lần đầu](#chạy-lần-đầu-trên-windows-bằng-docker).
- **Trạng thái từng hạng mục rubric và việc còn lại:** EDAI-1 và sheet final ở [docs/PLAN.md](docs/PLAN.md); EDAI-2 ở
  [docs/AUTONOMOUS_EXECUTION_STATUS.md](docs/AUTONOMOUS_EXECUTION_STATUS.md) và
  [ma trận truy vết](docs/plan/16-requirement-traceability-matrix.md).

## Mục lục

1. [Business domain](#business-domain)
2. [Sơ đồ triển khai hệ thống](#sơ-đồ-triển-khai-hệ-thống)
3. [Tóm tắt kết quả](#tóm-tắt-kết-quả)
4. [Những gì generator thực hiện](#những-gì-generator-thực-hiện)
5. [EDAI-2: LLM, agent và MLOps](#edai-2-llm-agent-và-mlops)
   - [Sơ đồ triển khai EDAI-2](#sơ-đồ-triển-khai-edai-2)
   - [Vận hành: CI/CD, secret, observability](#vận-hành-cicd-secret-observability)
   - [Kết quả EDAI-2](#kết-quả-edai-2)
   - [Chạy EDAI-2 trên máy dev](#chạy-edai-2-trên-máy-dev)
6. [Final: vòng đời của model](#final-vòng-đời-của-model)
7. [Cấu trúc repo](#cấu-trúc-repo)
8. [Chạy lần đầu trên Windows bằng Docker](#chạy-lần-đầu-trên-windows-bằng-docker)
9. [Sinh đủ 100GB và tiếp tục khi bị dừng](#sinh-đủ-100gb-và-tiếp-tục-khi-bị-dừng)
10. [Đọc code theo thứ tự](#đọc-code-theo-thứ-tự)
11. [Kiểm thử và phạm vi xác minh](#kiểm-thử-và-phạm-vi-xác-minh)
12. [Tài liệu chi tiết](#tài-liệu-chi-tiết)

## Business domain

Mô phỏng một cửa hàng thương mại điện tử bán điện tử, thời trang và đồ gia dụng.
Khách hàng đặt đơn gồm nhiều sản phẩm; thanh toán có thể thất bại rồi thử lại.
Website/app phát sự kiện xem hàng, thêm giỏ hàng và đặt đơn. Cổng thanh toán phát
callback có thể bị gửi lại. Tên, thương hiệu và mô tả đều là dữ liệu giả lập.

Nguồn gồm 6 bảng (`customers`, `products`, `orders`, `order_items`, `payments`, `customer_changes`) và 2 luồng sự kiện
(clickstream, payment callback). Gold là star schema: `dim_customer` (SCD2), `dim_product`, `dim_date`, `fact_orders`,
`fact_order_items`, các bảng `agg_` và feature table `feat_customer_orders_90d`. Chi tiết: [domain](docs/domain.md),
[thiết kế schema](docs/schema_design.md).

EDAI-2 dùng lại dữ liệu đó cho ba việc của cửa hàng: trả lời khách về chính sách giao hàng, đổi trả, bảo hành
(RAG trên 210 tài liệu tiếng Việt giả lập); dự đoán khách có mua trong 7 ngày tới (model trên feature của Feast); và
cho nhân viên hỏi bằng tiếng Việt để LLM viết SQL trên kho dữ liệu (LoRA text-to-SQL).

## Sơ đồ triển khai hệ thống

Mỗi khối là một deployable unit (một service hoặc stack trong file Compose). Mũi tên đi theo chiều dữ liệu, nhãn trên mũi tên là dữ liệu
được chuyển; mũi tên từ Airflow chỉ là lệnh chạy task, không mang dữ liệu.

```mermaid
flowchart LR
    GEN["generator<br/>(container Python)"]
    KAFKA["Kafka<br/>edai.clickstream<br/>edai.payment_callbacks"]
    AF["Airflow :8085<br/>DAG DP1, DP2, DP3, DP4"]
    DP1["dp1 job<br/>(image generator)"]
    SPK["spark-job<br/>(Spark 3.5, local mode)"]
    SRC[("MinIO<br/>source-department")]
    BRZ[("MinIO<br/>bronze")]
    SLV[("MinIO<br/>silver")]
    GLD[("MinIO gold<br/>Parquet + Iceberg")]
    PG[("PostgreSQL<br/>warehouse :5433")]
    DBT["dbt<br/>(docs :8089)"]
    DH["DataHub :9002<br/>(GMS + frontend)"]
    FLINK["Flink :8082<br/>JobManager + TaskManager"]
    FOUT[("output/flink_out")]
    HIS["Spark History :18081"]

    GEN -->|"B1. Parquet nguồn + _READY.json"| SRC
    AF -->|"B2. chạy DP1"| DP1
    SRC -->|"B3. file nguồn"| DP1
    DP1 -->|"B4. bản sao đã kiểm SHA256"| BRZ
    AF -->|"B5. chạy DP2, DP3"| SPK
    BRZ -->|"B6. Bronze"| SPK
    SPK -->|"B7. Silver stg_*"| SLV
    SLV -->|"B8. Silver"| SPK
    SPK -->|"B9. Gold dim_ fact_ agg_"| GLD
    GLD -->|"B10. Gold"| SPK
    SPK -->|"B11. feat_, bảng Iceberg"| GLD
    SPK -->|"B12. schema, lineage, assertions"| DH
    SPK -->|"B13. Gold dạng CSV, nạp bằng COPY"| PG
    DBT -->|"B14. SQL tạo int_, mart_"| PG

    GEN -->|"S1. clickstream, callback JSON"| KAFKA
    KAFKA -->|"S2. sự kiện"| FLINK
    FLINK -->|"S3. CSV theo cửa sổ"| FOUT
    AF -->|"S4. chạy DP4"| SPK
    KAFKA -->|"S5. sự kiện"| SPK
    SPK -->|"S6. Silver stream đã khử trùng"| SLV

    SPK -.->|"event log"| HIS

    linkStyle 0,1,2,3,4,5,6,7,8,9,10,11,12,13 stroke:#1f6feb,stroke-width:2px
    linkStyle 14,15,16,17,18,19 stroke:#e8590c,stroke-width:2px
```

- **Luồng batch (xanh, B1–B14):** generator ghi nguồn lên MinIO; Airflow chạy DP1 (nguồn → Bronze), DP2 (Bronze → Silver → Gold) và
  DP3 (feature table). Task validate của mỗi zone gửi metadata lên DataHub. Gold được xuất sang PostgreSQL, dbt dựng mart trên đó.
- **Luồng streaming (cam, S1–S6):** generator phát sự kiện vào Kafka; Flink SQL đếm theo cửa sổ, DP4 (Spark Structured Streaming)
  khử trùng rồi ghi Silver.
- **Nét đứt:** chỉ dành cho developer (event log để xem Spark UI sau khi job kết thúc).

Airflow không chạy Spark trong chính nó: mỗi task là một `DockerOperator` khởi động container `spark-job` hoặc image generator qua
Docker socket, và Spark chạy local mode trong container đó. Iceberg là định dạng bảng, không phải service: bảng Iceberg nằm trong
bucket `gold` (`gold/_iceberg`). Bốn khối MinIO là bốn bucket của cùng một service MinIO/Silo (S3 API :9010, console :9011).
Các khối thuộc các file Compose: `compose.yaml` (generator, MinIO, Kafka), `compose.spark.yaml`,
`compose.airflow.yaml`, `compose.flink.yaml`, `compose.warehouse.yaml` (PostgreSQL, dbt) và `compose.datahub.yaml`.

## Tóm tắt kết quả

Số đo thật, chạy trên Docker Desktop (Windows); chi tiết, cách chạy lại và ảnh minh chứng nằm trong từng tài liệu.

| Hạng mục | Kết quả | Tài liệu |
|---|---|---|
| Generator 100 GB | 618,3 triệu đơn, 1,58 tỷ dòng `order_items`, 18.589 file Parquet = 100,015 GB; validator DuckDB 41/41 kiểm tra đạt | [data_characteristics.md](docs/data_characteristics.md), [large_data.md](docs/large_data.md) |
| Pipeline DP1 → DP2 → DP3 | 3 DAG Airflow chạy thành công, nối tiếp nhau | [pipeline_04_airflow.md](docs/pipeline_04_airflow.md) |
| Spark tối ưu skew | 200.000 đơn: baseline 6,57 s → broadcast 1,18 s (−82%), cùng checksum ở cả 5 mode | [spark_optimization.md](docs/spark_optimization.md) |
| Spark schema evolution, duplicate | Đọc mặc định mất cột `failure_reason` (22.820 lý do); DP2 bỏ 10.208 dòng trùng, tránh thừa 162 tỷ VND | [spark_offline_problems.md](docs/spark_offline_problems.md) |
| Spark Structured Streaming (DP4) | Bỏ 34/2.302 callback trùng; clickstream trễ tới 599 s không mất event (watermark 1 phút làm mất 434) | [pipeline_05_stream.md](docs/pipeline_05_stream.md) |
| Flink | Baseline và bản tối ưu (late arrival, khử trùng callback, window), đối chiếu từng cửa sổ với Kafka | [pipeline_07_flink.md](docs/pipeline_07_flink.md) |
| Lakehouse | 200 → 1 file Parquet, quét toàn bảng 1,321 → 0,183 s | [data_storage.md](docs/data_storage.md) |
| Warehouse | Index PostgreSQL: Seq Scan → Index Scan / Index Only Scan cho 4 truy vấn | [data_storage.md](docs/data_storage.md) |
| Data governance | DataHub: dataset nguồn → feature, lineage DP1–DP3, assertions từ task validate | [data_governance.md](docs/data_governance.md) |
| Novel ideas | Iceberg (MERGE SCD2, time travel, z-order: 3.480 → 348 file) và dbt (PASS=30) | [novel_ideas.md](docs/novel_ideas.md) |

## Những gì generator thực hiện

| Yêu cầu | Cách thực hiện | Bằng chứng sinh khi chạy |
|---|---|---|
| Offline tối thiểu 100GB | Profile `full_100gb.json`; dừng khi tổng file Parquet thực tế >= 100.000.000.000 byte | `manifest.json`: `physical_source_bytes`, `rubric_100gb_met` |
| Skew | Khoảng 80% đơn giao TP.HCM; 75% danh mục điện tử khi số sản phẩm chia hết cho 4 | Phân bố thực tế trong `evidence/validation.json` |
| Schema evolution | File `payments` v1 không có `failure_reason`; v2 thêm cột string nullable | Schema vật lý trước/sau trong manifest; validator đọc từng file |
| Vấn đề offline khác | Khoảng 2% tổng dòng cuối của `order_items` là bản sao; cùng ID, `created_ts` tăng 1 giây | Số ID unique, tỷ lệ duplicate, chênh lệch tổng tiền trước/sau khử trùng |
| Lưu nguồn để ingest Bronze | Upload vào bucket `source-department`, marker `_READY.json` ghi sau cùng | `evidence/upload_report.json` và các object MinIO |
| Late arrivals | Một phần clickstream mobile đến muộn 300–600 giây | `stream/plan_report.json`; replay thật qua Kafka |
| Vấn đề streaming khác | Khoảng 1,5% callback cuối là bản gửi lại, cùng event/payment ID và payload | Báo cáo kế hoạch và `stream/delivery_report.json` sau khi Kafka ACK |
| Nguồn SCD2 | Ảnh chụp ban đầu, 5% khách đổi segment; một nửa nhóm này đổi lần nữa | `customer_changes` và kiểm tra lịch sử trong validator |
| Characteristics | Đếm dòng, byte, tỷ lệ skew, schema, n_unique/n_rows | Manifest và validator độc lập bằng DuckDB |

`2%` và `1,5%` dùng mẫu số **tổng dòng cuối cùng**, không phải số dòng gốc.
Tỷ lệ thực tế có sai số làm tròn nhỏ do số bản sao phải là số nguyên.
15% late là tỷ lệ trên **clickstream mobile**, không phải trên toàn bộ sự kiện.

## EDAI-2: LLM, agent và MLOps

EDAI-2 chạy trên máy dev: cluster k3d `edai` (GPU RTX 4060 8 GB cho vLLM) cộng các service Docker Compose của EDAI-1.
Phần hạ tầng cloud (R44, R45) được dựng thật trên AWS bằng Terraform và Ansible, kiểm xong rồi gỡ để không tốn phí (xem
[infrastructure.md](docs/edai2/infrastructure.md) mục 7). Kế hoạch, kiến trúc mục tiêu và lý do từng quyết định nằm ở
[docs/plan/](docs/plan/00-executive-summary.md); trạng thái từng task ở
[AUTONOMOUS_EXECUTION_STATUS.md](docs/AUTONOMOUS_EXECUTION_STATUS.md).

### Sơ đồ triển khai EDAI-2

Mỗi khối là một deployable unit: một Deployment/StatefulSet trong k3d, một service Compose, hoặc một container task do
Airflow khởi động. Thư viện (Feast SDK, Ragas, MCP SDK) không có khối riêng. Mũi tên đi theo chiều dữ liệu được chuyển,
đánh số theo từng luồng; câu trả lời đi ngược lại đúng đường của câu hỏi nên không vẽ thêm. Vòng tròn là người dùng, không
phải khối triển khai.

```mermaid
flowchart LR
    U((Người dùng))
    subgraph DEV["Docker Compose trên máy dev"]
        AF["Airflow<br/>DAG RAG, materialize"]
        RT["rag-tasks<br/>(task container)"]
        FR["feature-repo<br/>(task container Feast)"]
        KAFKA["Kafka"]
        SP["edai-stream-push<br/>(Spark Structured Streaming)"]
        FS["feast-server<br/>(push API)"]
        S3[("MinIO<br/>rag-raw, gold, Feast offline")]
        PG[("PostgreSQL + pgvector<br/>Feast online store")]
        DH["DataHub"]
    end
    subgraph K8S["Cluster k3d edai"]
        NG["NGINX Ingress<br/>TLS, basic auth, API key"]
        UI["kagent UI"]
        KC["kagent controller<br/>(A2A endpoint của agent)"]
        CO["coordinator<br/>WorkerPool wp-coordinator"]
        SA["data-agent, ml-rag-agent<br/>WorkerPool wp-specialists"]
        GM["agentgateway-mcp<br/>MCP + A2A gateway"]
        AD["a2a-delegate"]
        FM["feature-mcp<br/>MCP + REST Web API"]
        RM["rag-mcp"]
        MM["ml-mcp"]
        KS["KServe predictor<br/>purchase-propensity"]
        KFP["Kubeflow Pipelines<br/>(một pod mỗi bước)"]
        ML["MLflow"]
        GL["agentgateway-proxy<br/>LLM gateway"]
        RO["llm-d router<br/>Envoy + EPP"]
        VL["vLLM trên GPU<br/>Qwen3-4B + 2 LoRA"]
    end

    AF -->|"R1. chạy chunk, embed, write-online, validate"| RT
    S3 -->|"R2. tài liệu + manifest, kiểm SHA256"| RT
    RT -->|"R3. chunk + embedding (offline)"| S3
    RT -->|"R4. chunk + vector (online)"| PG
    RT -->|"R5. lineage, schema, assertion"| DH

    AF -->|"F1. chạy materialize mỗi giờ"| FR
    S3 -->|"F2. snapshot mới của feat_customer_orders_90d"| FR
    FR -->|"F3. feature tăng dần"| PG

    KAFKA -->|"S1. clickstream"| SP
    SP -->|"S2. feature 1 giờ theo khách"| FS
    FS -->|"S3. online"| PG
    FS -->|"S4. offline"| S3

    S3 -->|"M1. feature offline, point-in-time"| KFP
    KFP -->|"M2. model, dataset, metric; alias latest, production"| ML
    ML -->|"M3. model @production đóng vào image"| KS

    U -->|"Q1. câu hỏi qua HTTPS"| NG
    NG -->|"Q2. đã qua basic auth"| UI
    UI -->|"Q3. tin nhắn"| KC
    KC -->|"Q4. phiên trên worker ấm"| CO
    CO -->|"Q5. tool a2a_delegate"| GM
    GM -->|"Q6. /mcp"| AD
    AD -->|"Q7. A2A SendMessage"| GM
    GM -->|"Q8. /a2a/data-agent, /a2a/ml-rag-agent"| KC
    KC -->|"Q9. phiên trên worker ấm"| SA
    SA -->|"Q10. tools/call, scope theo agent"| GM
    GM -->|"Q11. feature_get_*"| FM
    GM -->|"Q11. rag_search_chunks"| RM
    GM -->|"Q11. ml_predict_purchase"| MM
    PG -->|"Q12. feature online"| FM
    PG -->|"Q12. top-k cosine"| RM
    PG -->|"Q12. feature online"| MM
    MM -->|"Q13. feature, giao thức KServe V1"| KS

    CO -->|"L1. prompt + tool schema"| GL
    SA -->|"L1. prompt + tool schema"| GL
    GL -->|"L2. API key, rate limit, chặn PII"| RO
    RO -->|"L3. chọn pod theo prefix cache và tải"| VL

    U -->|"W1. HTTPS + API key"| NG
    NG -->|"W2. REST /v1/users/{id}/features"| FM

    linkStyle 0,1,2,3,4 stroke:#2f9e44,stroke-width:2px
    linkStyle 5,6,7 stroke:#e8590c,stroke-width:2px
    linkStyle 8,9,10,11 stroke:#9c36b5,stroke-width:2px
    linkStyle 12,13,14 stroke:#0c8599,stroke-width:2px
    linkStyle 15,16,17,18,19,20,21,22,23,24,25,26,27,28,29,30,31 stroke:#1f6feb,stroke-width:2px
    linkStyle 32,33,34,35 stroke:#c92a2a,stroke-width:2px
    linkStyle 36,37 stroke:#495057,stroke-width:2px
```

| Luồng | Nội dung | Tài liệu |
|---|---|---|
| R (xanh lá) | DAG `edai_rag_pipeline`: tài liệu → chunk 256 token → embedding → Feast offline và online, lineage lên DataHub | [rag_pipeline.md](docs/edai2/rag_pipeline.md) |
| F (cam) | DAG `edai_feast_materialize`: chỉ nạp snapshot mới của feature batch vào online store | [feature_store.md](docs/edai2/feature_store.md) |
| S (tím) | Job streaming đọc Kafka, push feature vào cả online lẫn offline qua feast-server | [feature_store.md](docs/edai2/feature_store.md) mục 5 |
| M (lục lam) | KFP huấn luyện từ Feast offline, MLflow giữ version và alias, KServe phục vụ image chứa model | [ml_platform.md](docs/edai2/ml_platform.md) |
| Q (xanh dương) | Người dùng hỏi coordinator; coordinator giao việc qua A2A gateway; agent gọi tool qua MCP gateway | [agent_platform.md](docs/edai2/agent_platform.md), [mcp_services.md](docs/edai2/mcp_services.md) |
| L (đỏ) | Mọi agent gọi LLM qua một gateway; router llm-d chọn pod vLLM | [llm_platform.md](docs/edai2/llm_platform.md) |
| W (xám) | Web API REST của feature-mcp cho client ngoài, qua HTTPS và API key | [mcp_services.md](docs/edai2/mcp_services.md) mục 9 |

Agent và MCP server không gọi thẳng nhau: NetworkPolicy chỉ cho MCP server nhận request từ namespace của gateway, ingress
và monitoring, nên mọi lời gọi tool đều qua kiểm key, scope tool và rate limit của gateway.

### Vận hành: CI/CD, secret, observability

```mermaid
flowchart LR
    OP((Người vận hành))
    subgraph DEV["Docker Compose trên máy dev"]
        GIT[("Lịch sử commit<br/>.git, mount chỉ đọc")]
        JK["Jenkins"]
        REG[("Registry<br/>localhost:5000")]
        LF["Langfuse"]
    end
    subgraph K8S["Cluster k3d edai"]
        VA["Vault"]
        ESO["External Secrets Operator"]
        WL["Workload EDAI-2<br/>MCP server, agent, Job CI"]
        AR["agentregistry"]
        FB["Fluent Bit"]
        ES[("Elasticsearch")]
        KB["Kibana"]
        OT["OTel Collector"]
        JG["Jaeger"]
        PR["Prometheus"]
        GF["Grafana"]
        NG["NGINX Ingress"]
    end

    GIT -->|"C1. commit mới, quét mỗi 2 phút"| JK
    VA -->|"C2. secret, che trong log"| JK
    LF -->|"C3. prompt nhãn production"| JK
    JK -->|"C4. image, tag = commit"| REG
    REG -->|"C5. node kéo image"| WL
    JK -->|"C6. helm upgrade, kubectl apply; rollback khi smoke hoặc golden trượt"| WL
    JK -->|"C7. arctl apply agent, MCP server"| AR

    VA -->|"V1. secret, xác thực bằng Kubernetes auth"| ESO
    ESO -->|"V2. Secret Kubernetes"| WL

    WL -->|"O1. log JSON trên stdout"| FB
    FB -->|"O2. log"| ES
    ES -->|"O3. log"| KB
    WL -->|"O4. span OTLP"| OT
    OT -->|"O5. span"| JG
    WL -->|"O6. /metrics"| PR
    PR -->|"O7. metric"| GF

    GF -->|"U1. dashboard"| NG
    KB -->|"U1. log"| NG
    JG -->|"U1. trace"| NG
    AR -->|"U1. danh mục agent, MCP server"| NG
    NG -->|"U2. HTTPS, basic auth, rate limit"| OP

    linkStyle 0,1,2,3,4,5,6 stroke:#1f6feb,stroke-width:2px
    linkStyle 7,8 stroke:#c92a2a,stroke-width:2px
    linkStyle 9,10,11,12,13,14,15 stroke:#2f9e44,stroke-width:2px
    linkStyle 16,17,18,19,20 stroke:#495057,stroke-width:2px
```

- **C (CI/CD):** job Jenkins tự chạy khi có commit chạm đúng đường dẫn của nó; job có deploy tự rollback khi kiểm sau deploy trượt
  ([cicd.md](docs/edai2/cicd.md)).
- **V (secret):** mọi secret nằm trong Vault; pod nhận qua External Secrets, Jenkins đọc qua plugin Vault. Không có secret
  trong repo.
- **O (observability):** log, trace, metric của mọi namespace ([observability.md](docs/edai2/observability.md)).
- **U (UI):** Grafana, Kibana, Jaeger, kagent UI và agentregistry chỉ mở qua NGINX, HTTPS và basic auth.
- Quyền, gateway, NetworkPolicy và sandbox: [security.md](docs/edai2/security.md).

### Kết quả EDAI-2

Số đo thật trên máy dev (k3d), trừ dòng IaC chạy trên AWS. Mỗi dòng dẫn tới tài liệu có cách chạy lại và file bằng chứng.

| Hạng mục (rubric) | Kết quả | Tài liệu |
|---|---|---|
| LLM platform (R03–R07) | llm-d router + vLLM Qwen3-4B FP8 trên 1 GPU. Sau tối ưu, 16 request đồng thời: 400 so với 102 token/s, TTFT 1,26 s so với 14,9 s. LoRA text-to-SQL khớp đáp án: base 1/6, v1 4/6, v2 6/6. Gateway trả 200 / 401 / 451 (PII) / 429. Một ModelConfig cho cả 3 agent | [llm_platform.md](docs/edai2/llm_platform.md) |
| RAG + governance (R09, R10) | 210 tài liệu → 444 chunk, offline = online = 444, recall@5 = 1,0 trên 50 câu golden; lineage, owner, tag, glossary, assertion trên DataHub | [rag_pipeline.md](docs/edai2/rag_pipeline.md) |
| Feature store (R11, R12) | Materialize tăng dần: lần chạy sau DP3 chỉ nạp 4 000 dòng của 2 snapshot mới; streaming push lên online sau 18 s, offline khớp point-in-time | [feature_store.md](docs/edai2/feature_store.md) |
| ML (R13–R15) | KFP từ Feast offline tới MLflow; ROC-AUC 0,696, log-loss 0,371 so với baseline 0,416; alias `latest` / `production` do cổng promotion tự gắn; KServe Standard, model nằm trong image | [ml_platform.md](docs/edai2/ml_platform.md) |
| MCP server, Web API, test (R16–R18, R28–R32) | 3 MCP server + `a2a-delegate`: coverage 100%, mutation 83,5–98,8%; Locust 50 user p95 6 ms, lỗi 0% (SLA p95 ≤ 300 ms, lỗi ≤ 1%); rolling update 0 lỗi | [mcp_services.md](docs/edai2/mcp_services.md) |
| Gateway (R23, R24) | MCP gateway: key theo agent, scope tool bằng CEL, rate limit, chặn giả danh caller; A2A gateway 9/9 kiểm tra | [mcp_services.md](docs/edai2/mcp_services.md) mục 8, [agent_platform.md](docs/edai2/agent_platform.md) mục 5 |
| Agent (R19–R22, R25–R27) | Golden: data-agent 5/5, ml-rag-agent 4/4, coordinator 3/3. Sandbox gVisor, egress 8/8 kiểm tra. KEDA 2 → 4 → 2. Fleet 20 phiên, khởi động lạnh 2,80 s, ấm 0,35 s. agentregistry: 4 MCP server, 3 agent | [agent_platform.md](docs/edai2/agent_platform.md) |
| CI/CD (R33–R36) | Job `rag-pipeline`, `data-agent`, `coordinator`, `stream-features`: chạy xanh, rollback đã thử ở cả 4; prompt lấy từ Langfuse lúc deploy | [cicd.md](docs/edai2/cicd.md) |
| NGINX (R37–R43) | HTTPS cho Grafana, Kibana, Jaeger, kagent UI, agentregistry, Web API; 300 request vào UI: 116 × 200, 184 × 429 | [infrastructure.md](docs/edai2/infrastructure.md) mục 6 |
| IaC, Vault (R44, R45, R54) | Terraform trên AWS: plan lại 7 module `No changes`, 2 node EKS Ready; Ansible `failed=0`; Vault tự unseal bằng KMS, ESO trên EKS đồng bộ secret | [infrastructure.md](docs/edai2/infrastructure.md) mục 7 |
| Observability (R46–R51) | Dashboard Web API, tài nguyên, LLM, agent; log mọi namespace trên Kibana; một trace ID tìm ra log của 4 service | [observability.md](docs/edai2/observability.md) |
| A/B (R52, R53) | Agent: hai lần đo, 30/30 mỗi nhánh, giữ A. LLM: chạy SQL thật, v1 80%, v2 100% | [observability.md](docs/edai2/observability.md) mục 7, [llm_platform.md](docs/edai2/llm_platform.md) mục 7 |
| Novel ideas (R56, R57) | Cổng Ragas chặn cấu hình chunk 16/2 (faithfulness 0,78 < 0,94) mà kiểm recall cũ để lọt; Chaos Mesh E1–E4: lỗi ≤ 0,08% khi có bảo vệ, 7–100% khi không | [novel-ideas.md](docs/edai2/novel-ideas.md) |
| Tài liệu (R02, R55) | `python scripts/check_docs.py`: mọi file, class, hàm có docstring; mọi link tương đối tồn tại; mọi ảnh trong `docs/` có tài liệu nhắc tới | [scripts/check_docs.py](scripts/check_docs.py) |

Phần ứng dụng chạy trên cluster local; EKS và VM trên AWS đã dựng để kiểm rồi gỡ. Web API có domain công khai
`api.edaidu.duckdns.org` với chứng chỉ Let's Encrypt, DNS trỏ về `127.0.0.1` nên chỉ mở được trên máy chạy cluster.

### Chạy EDAI-2 trên máy dev

Cần Docker Desktop (WSL2, khoảng 12 GB RAM cho VM), GPU NVIDIA và `k3d`. Mọi bước nằm trong
[infra/local/cluster.sh](infra/local/cluster.sh); helm và các CLI khác chạy trong image `edai/local-tools:dev`.
Hướng dẫn đầy đủ từ máy trống đến khi chạy hết EDAI-1 và EDAI-2, kèm cách tạm dừng, bật lại và xử lý sự cố:
[docs/run_guide.md](docs/run_guide.md).

```bash
docker compose -p edai-synthetic -f compose.yaml -f compose.feast.yaml up -d minio feast-pg   # MinIO, PostgreSQL/pgvector
bash infra/local/cluster.sh up        # tạo cluster k3d edai
bash infra/local/cluster.sh base      # Vault (tự khởi tạo, khóa unseal ở ~/.edai), ESO, cert-manager, Prometheus/Grafana, NGINX
bash infra/local/cluster.sh link      # Service minio.data, postgres.data trỏ ra Compose
bash infra/local/cluster.sh llm       # llm-d router + vLLM + LLM gateway (cần GPU)
bash infra/local/cluster.sh ml        # MLflow, KFP, KServe; rồi train, serve
bash infra/local/cluster.sh mcp       # 3 MCP server + MCP gateway; rồi routes (NGINX, HTTPS)
bash infra/local/cluster.sh kagent    # kagent + Agent Substrate; rồi agents, registry
bash infra/local/cluster.sh jenkins   # Jenkins + registry localhost:5000; rồi langfuse, stream, rag-eval
```

Mỗi lệnh kiểm (`golden`, `a2a-check`, `scale-check`, `fleet-check`, `obs-check`, `trace-check`, `ab`, `chaos`, ...) in
kết quả và trả mã thoát khác 0 khi trượt. Máy 16 GB RAM không chạy được mọi thứ cùng lúc; cách tạm tắt và bật lại từng phần
ở [AUTONOMOUS_EXECUTION_STATUS.md](docs/AUTONOMOUS_EXECUTION_STATUS.md).

## Final: vòng đời của model

Bài toán: **khách có mua lại trong 7 ngày tới không**. EDAI-2 đã có pipeline train và một InferenceService. Phần này lo việc xảy ra sau đó: dữ
liệu đổi thì ai biết, và model mới lên thay model cũ thế nào cho an toàn. Ký hiệu như các sơ đồ trên: mỗi khối là một deployable unit.

```mermaid
flowchart LR
    U((Client))
    subgraph DEV["Docker Compose trên máy dev"]
        AF["Airflow<br/>DAG edai_drift, mỗi ngày"]
        JK["Jenkins<br/>job ml-model"]
        S3[("MinIO<br/>Feast offline, version DVC")]
        PG[("PostgreSQL<br/>Feast online")]
    end
    subgraph K8S["Cluster k3d edai"]
        NG["NGINX Ingress"]
        MM["ml-mcp<br/>2–5 pod"]
        WP["waypoint<br/>Istio ambient"]
        A["KServe A<br/>model đang phục vụ"]
        B["KServe B<br/>model mới, chỉ lúc thử"]
        BR["Knative broker"]
        DA["drift-api<br/>2–5 pod"]
        PW["PushGateway"]
        PR["Prometheus"]
        GF["Grafana"]
        KFP["Kubeflow Pipelines<br/>+ Trainer 2 node"]
        ML["MLflow"]
    end

    U -->|"P1. mã khách, HTTPS + mật khẩu"| NG
    NG -->|"P2. mã khách"| MM
    PG -->|"P3. feature của khách"| MM
    MM -->|"P4. feature, mTLS"| WP
    WP -->|"P5. 80–100%"| A
    WP -->|"P5. 0–20%"| B

    A -->|"D1. bản sao request, response"| BR
    BR -->|"D2. CloudEvents"| DA
    DA -->|"D3. PSI của request gần nhất"| PR
    S3 -->|"D4. bản feature mới nhất"| AF
    AF -->|"D5. PSI của bản feature đó"| PW
    PW -->|"D6. metric"| PR
    PR -->|"D7. dashboard drift, A/B"| GF

    AF -->|"T1. có drift: yêu cầu train lại"| KFP
    S3 -->|"T2. feature + label"| KFP
    KFP -->|"T3. version dữ liệu, chỉ phần đã đổi"| S3
    KFP -->|"T4. model, metric"| ML
    ML -->|"T5. model production"| JK
    JK -->|"T6. image chứa model, để thử A/B"| B
    JK -->|"T7. đạt thì thay A"| A

    linkStyle 0,1,2,3,4,5 stroke:#1f6feb,stroke-width:2px
    linkStyle 6,7,8,9,10,11,12 stroke:#e8590c,stroke-width:2px
    linkStyle 13,14,15,16,17,18,19 stroke:#9c36b5,stroke-width:2px
```

- **P (xanh, dự đoán):** client chỉ biết mã khách; `ml-mcp` tự lấy feature và là service duy nhất được mesh cho gọi model.
- **D (cam, phát hiện drift):** hai đường dùng cùng một công thức PSI: từng request thật, và bản feature mới nhất mỗi ngày.
- **T (tím, train lại và thay model):** model mới phải qua cổng promotion, rồi nhận 20% request thật, rồi mới thay model cũ.

| Hạng mục (rubric) | Kết quả | Tài liệu |
|---|---|---|
| Drift và label từ generator (F15–F17) | Khối `drift` trong config; bảng label đúng 2 cột, 34 mốc thời gian | [data_drift.md](docs/final/data_drift.md) |
| Notebook, train nhiều node, version dữ liệu (F22, F24, F26) | ROC-AUC 0,693; TrainJob 2 node cùng dựng một model; DVC chỉ tải lên phần đã đổi | [ml_training.md](docs/final/ml_training.md) |
| Hai Web API (F02–F09, F41) | Dự đoán theo mã khách; drift trực tiếp. 25 request/giây: 2 → 3 và 2 → 5 pod, p95 54 ms. Coverage 100%, mutation 88,7% và 95,2% | [web_api.md](docs/final/web_api.md) |
| DAG drift và train lại (F49, F50) | Dữ liệu thường: PSI ≤ 0,01, không train. Dữ liệu đã đổi: PSI tới 1,01, tự gọi Kubeflow | [drift_retrain.md](docs/final/drift_retrain.md) |
| CI/CD (F29–F31, F34) | Job `dp1`, `dp2`, `dp3`, `drift-api` xanh, rollback đã thử; CI tìm ra 3 lỗi thật, đã sửa | [cicd.md](docs/final/cicd.md) |
| Mesh và A/B (F51, F52, F54) | Chỉ `ml-mcp` gọi được model, 6/6 ca đúng; Jenkins cho v17 nhận 20% request, đạt rồi mới thay v13 | [mesh_ab.md](docs/final/mesh_ab.md) |
| Design pattern, thiết kế mức thấp (F55, F56), TTL (F21) | 5 pattern, 5 lớp chính; TTL của ba feature view kèm lý do | [design.md](docs/final/design.md), [feature_store.md](docs/edai2/feature_store.md) mục 6 |
| Novel ideas (F57, F58) | TreeSHAP cho từng khách; Schemathesis tìm ra 5 lỗi hợp đồng API, đã sửa | [novel_ideas.md](docs/final/novel_ideas.md) |

Các mục còn lại của rubric dùng chung với EDAI-2; bảng nối từng mục với bằng chứng ở [docs/PLAN.md](docs/PLAN.md) mục 2.1.

## Cấu trúc repo

| Đường dẫn | Vai trò |
|---|---|
| `generate_data.py` | Script bắt đầu, tự chạy sinh dữ liệu + kiểm tra + tạo lịch stream |
| `edai_generator/config.py` | Cấu hình, kiểm tra tham số và fingerprint |
| `edai_generator/model.py` | Quy tắc nghiệp vụ, ID, giá, đơn hàng, thanh toán |
| `edai_generator/schemas.py` | Kiểu dữ liệu Arrow và hai phiên bản payment schema |
| `edai_generator/offline.py` | Ghi Parquet theo lô, checkpoint và báo cáo dung lượng |
| `edai_generator/validate.py` | Đọc file thật, kiểm tra quan hệ và thống kê |
| `edai_generator/streaming.py` | Tạo lịch đến muộn/duplicate; producer và consumer Kafka |
| `edai_generator/storage.py` | Upload MinIO có kiểm chứng và chạy lại được |
| `pipelines/dp1_source_to_bronze.py` | Ingest raw Bronze, kiểm chứng SHA256/dòng/schema, ledger và marker thành công |
| `spark_jobs/` | Các job Spark (liệt kê bên dưới) và thư viện dùng chung: contract, transform Silver/Gold, công bố snapshot |
| `infra/` | Dockerfile của Spark (S3A, Iceberg, dependency khóa phiên bản), Airflow và Flink |
| `tests_spark/` | Kiểm thử Spark/Parquet thật với metadata storage mô phỏng |
| `edai_generator/__main__.py` | Các lệnh CLI |
| `configs/` | Bản nhỏ, lịch sử ML, calibration 100MB và bản tối thiểu 100GB |
| `tests/` | Kiểm thử dữ liệu, resume, target và lỗi transport |
| `docs/` | Tài liệu từng phần (link ở [Tài liệu chi tiết](#tài-liệu-chi-tiết)); ảnh minh chứng trong `docs/images/` |
| `evidence/` | Kết quả chạy thật đã lưu: kiểm thử, benchmark, lakehouse, Iceberg, dbt (xem `evidence/README.md`) |
| `output/` | Dữ liệu bạn sinh, được bind-mount thành `/data` trong container |
| `compose.yaml` | Stack độc lập Generator + MinIO + Kafka |
| `compose.addon.yaml` | Dùng lại MinIO/Kafka của stack `edai-foundation` trước đó |
| `compose.spark.yaml` | Overlay thêm Spark cho stack độc lập `compose.yaml` |
| `Dockerfile`, `Dockerfile.baseline` | Bản multi-stage và bản gốc để đo kích thước |
| `spark_jobs/dp2_bronze_to_silver.py`, `dp3_silver_to_gold.py` | DP2: Bronze → Silver (`stg_*`) → Gold (`dim_`, `fact_`, `agg_`) |
| `spark_jobs/feat_customer_orders.py` | DP3: bảng `feat_customer_orders_90d` có `event_timestamp` + `created` |
| `spark_jobs/dp4_stream_to_silver.py` | Kafka → Silver bằng Spark Structured Streaming (khử trùng, late) |
| `spark_jobs/validate_zone.py`, `datahub_emit.py` | Stage validate cho từng zone trong Airflow; gửi schema, lineage và assertions lên DataHub |
| `spark_jobs/bench_offline.py` | Benchmark baseline và các mức tối ưu skew |
| `spark_jobs/lakehouse_compact.py`, `export_warehouse.py` | Compaction/partition lakehouse; xuất Gold sang PostgreSQL |
| `spark_jobs/lakehouse_iceberg.py` | Novel idea: bảng Iceberg cho Gold (MERGE SCD2, time travel, z-order) |
| `flink_jobs/` | Flink SQL baseline và tối ưu (late, dedup, window) |
| `airflow/dags/` | 3 DAG pipeline (DP1, DP2, DP3) và DAG stream DP4 |
| `warehouse_sql/` | Nạp, truy vấn và index PostgreSQL |
| `dbt/` | Novel idea: model dbt trên warehouse (`int_`, `mart_`) và test dữ liệu |
| `scripts/` | Sinh tài liệu đặc tính dữ liệu, demo schema evolution, tổng hợp kết quả Flink |
| `compose.airflow.yaml`, `compose.flink.yaml`, `compose.warehouse.yaml`, `compose.datahub.yaml` | Overlay Airflow, Flink, PostgreSQL + dbt, DataHub |

Thêm cho EDAI-2:

| Đường dẫn | Vai trò |
|---|---|
| `docs/plan/` | Kế hoạch EDAI-2: phân tích rubric, kiến trúc mục tiêu, roadmap, rủi ro, ma trận truy vết yêu cầu |
| `docs/edai2/` | Tài liệu từng phần EDAI-2; bằng chứng chạy thật (log, ảnh, báo cáo) trong `docs/edai2/evidence/` |
| `feature_repo/`, `compose.feast.yaml` | Feast: entity, feature view, materialize tăng dần; PostgreSQL + pgvector làm online store |
| `pipelines/rag/` | Task của DAG RAG (chunk, embed, write-online, validate, DataHub); `eval/` là cổng Ragas |
| `spark_jobs/stream_features_push.py` | Job streaming: Kafka → feature 1 giờ → Feast push online và offline |
| `ml/` | Huấn luyện, pipeline KFP (`pipelines/`), cổng promotion, predictor KServe (`serving/`) |
| `llm/` | Bộ dữ liệu và huấn luyện LoRA text-to-SQL, tóm tắt benchmark, đánh giá A/B |
| `services/` | `common/` (khung FastAPI + MCP dùng chung), `feature-mcp`, `rag-mcp`, `ml-mcp`, `a2a-delegate` |
| `helm/` | Chart `mcp-server` (dùng cho mọi MCP server) và `llm-server` (vLLM) |
| `infra/k8s/` | Manifest theo khu vực: agents, ci, chaos, ingress, llm, mcp, ml, monitoring, observability |
| `infra/local/` | `cluster.sh` dựng và kiểm cluster k3d; values, node image có GPU, image tools, Jenkins local |
| `infra/helm/` | `install.sh` cài các chart theo thứ tự; values khóa phiên bản |
| `infra/aws/` | Terraform trên AWS (đã chạy): bootstrap, budget, network, iam, registry, storage, eks, vm |
| `infra/terraform/` | Bản Terraform cho GCP viết trước khi chuyển sang AWS (chỉ `validate`) |
| `infra/ansible/` | Role `common`, `docker`, `vault`, `jenkins`, `langfuse` cho VM ops |
| `infra/agentregistry/` | Khai báo 3 agent và các MCP server để `arctl apply` |
| `jenkins/` | Jenkinsfile của các job CI/CD và script dùng chung (test service, smoke, cổng Ragas, prompt Langfuse) |
| `loadtest/` | Locust, golden test agent, kiểm gateway, ingress, fleet, chaos, các probe |
| `scripts/check_docs.py` | Kiểm docstring, link và ảnh trong tài liệu (R55) |

Thêm cho sheet final:

| Đường dẫn | Vai trò |
|---|---|
| `docs/final/` | Tài liệu từng phần của sheet final; bằng chứng chạy thật trong `docs/final/evidence/` |
| `services/drift-api/` | Web API phát hiện drift theo thời gian thực |
| `ml/notebooks/` | Notebook huấn luyện từ Feast offline store tới file `.joblib` |
| `ml/drift.py`, `ml/drift_job.py`, `airflow/dags/edai_drift.py` | Công thức PSI dùng chung; job và DAG kiểm drift mỗi ngày, gọi Kubeflow train lại |
| `ml/distributed.py`, `ml/data_version.py` | Train XGBoost trên nhiều node (Kubeflow Trainer); version dữ liệu tăng dần (DVC) |
| `ml/model_ab.py`, `jenkins/model-ab.sh` | A/B test hai version model |
| `infra/k8s/ml/model-mesh.yaml`, `drift-events.yaml` | Chia request và quyền gọi model (Istio); đường sự kiện KServe → Knative → `drift-api` |
| `jenkins/data-pipeline.Jenkinsfile` | CI/CD của DP1, DP2, DP3 |

## Chạy lần đầu trên Windows bằng Docker

Giải nén để `D:\edai-synthetic-generator` chứa trực tiếp `compose.yaml`.
Mở thư mục này bằng VS Code và bật Docker Desktop ở chế độ Linux containers.
Các lệnh dưới đây chạy trong **PowerShell**. Không cần cài Python/pip trên Windows.

### 1. Kiểm tra đúng thư mục và build image

```powershell
cd D:\edai-synthetic-generator
docker version
docker compose version
docker compose config --services
if (!(Test-Path .env)) { Copy-Item .env.example .env }
docker compose build generator
```

Với `docker compose --profile tools config --services`, danh sách phải có `generator`, `minio`, `kafka-init`, `kafka`.
Nếu báo `no such service: kafka`, kiểm tra đang ở đúng thư mục chứa file Compose
này. Build lần đầu cần Internet để tải image và các dependency đã khóa phiên bản.

### 2. Sinh bộ nhỏ và kiểm tra

```powershell
docker compose run --rm generator offline --config configs/smoke.json --out /data/smoke
docker compose run --rm generator validate --out /data/smoke --checksums
```

Trên Windows, dữ liệu nằm trong `output\smoke\source\offline\` gồm sáu thư mục:
`customers`, `products`, `orders`, `order_items`, `payments`, `customer_changes`. Mỗi thư mục chứa
các file Parquet; không cần mở Parquet bằng Excel.

Kết quả đã kiểm tra của profile mặc định: 2.000 khách hàng, 1.000 sản phẩm,
12.000 đơn, 30.591 dòng chi tiết kể cả duplicate, 13.523 lần thử thanh toán và 2.150 dòng lịch sử khách hàng.
Kết quả validator cần có `"passed": true`. Với bộ nhỏ, `rubric_100gb_met` là
**false**; đây là thông tin đúng vì bộ nhỏ chưa đạt 100GB.

Xem vài bản ghi:

```powershell
docker compose run --rm generator preview /data/smoke/source/offline/orders/part-000000000001.parquet
docker compose run --rm generator preview /data/smoke/source/offline/payments/part-000000000001.parquet
docker compose run --rm generator preview /data/smoke/source/offline/payments/part-000000006001.parquet
```

Lệnh thứ hai in schema payment v1; lệnh thứ ba in v2 có `failure_reason`.

### 3. Lưu vào nguồn MinIO

```powershell
docker compose up -d minio
docker compose run --rm generator upload --out /data/smoke --prefix synthetic/smoke
```

Mở <http://localhost:9011>. Tài khoản nằm trong `.env`;
giá trị demo mặc định là `labadmin` / `local_demo_change_this_2026`.
Trong bucket `source-department` sẽ có:

- `synthetic/smoke/source/offline/...`: dữ liệu nguồn.
- `synthetic/smoke/metadata/...`: cấu hình, inventory và manifest.
- `synthetic/smoke/_READY.json`: tín hiệu nguồn đã upload xong.

Chạy [DP1 nguồn → Bronze](docs/pipeline_01_bronze.md) để ingest vùng này bằng Python/S3.
Spark Silver đã có trong [overlay và hướng dẫn DP2a](docs/pipeline_02_silver.md).
Gold, feature table và Airflow xem [pipeline_03_gold.md](docs/pipeline_03_gold.md) và [pipeline_04_airflow.md](docs/pipeline_04_airflow.md).
Các bản sao trên MinIO **không được cộng thêm** vào dung lượng generator.
Chạy lại lệnh upload sẽ bỏ qua các file đã được xác nhận bằng kích thước và metadata.

### 4. Tạo sự kiện và gửi Kafka

```powershell
docker compose up -d --wait kafka
docker compose run --rm generator plan-stream --out /data/smoke --orders 2000
docker compose run --rm generator produce --out /data/smoke --speed 60 --fresh-topics
docker compose run --rm generator consume --out /data/smoke --limit 100 --timeout 30
```

- `plan-stream` tạo dữ liệu và lịch đến bằng Python. Chưa gửi Kafka ở bước này.
- `produce` tạo hai topic `edai.clickstream`, `edai.payment_callbacks` nếu chưa có,
  rồi gửi và kiểm tra ACK của broker. Topic đã có message thì lệnh dừng (replay lần hai làm mọi event
  thành bản trùng đến muộn); `--fresh-topics` xóa và tạo lại topic, `--append` cố ý ghi thêm.
- `--speed 60` tăng tốc 60 lần: giữ thời gian sự kiện lịch sử để nối với dữ liệu
  offline, vẫn gửi theo thứ tự đến đã bị đảo bởi độ trễ.
- `consume` ghi mẫu nhận được vào `output\smoke\evidence\kafka_sample.jsonl`.
  Đây là mẫu kiểm tra kết nối, không phải đối soát toàn bộ topic.

Để minh họa độ trễ **5–10 phút theo đồng hồ thực**, dùng một topic prefix riêng:

```powershell
docker compose run --rm generator plan-stream --out /data/smoke --orders 200 --topic-prefix edai.wall
docker compose run --rm generator produce --out /data/smoke --clock wall --speed 1
```

Lần này phải đợi các sự kiện muộn thật; thời lượng dự kiến nằm trong
`plan_report.json` → `logical_duration_seconds`. `event_ts` được dịch sang thời
gian hiện tại; `source_event_ts` vẫn giữ thời gian gốc. Xem quy tắc sử dụng hai
trường này trong [docs/data_contracts.md](docs/data_contracts.md).

Đọc thêm lịch sử replay, kiểm tra topic và lỗi kết nối trong
[docs/run_windows.md](docs/run_windows.md).

## Sinh đủ 100GB và tiếp tục khi bị dừng

Chạy calibration trước để biết tốc độ máy và kiểm tra dung lượng:

```powershell
docker compose run --rm generator offline --config configs/calibrate.json --out /data/calibrate
```

Sau khi bộ nhỏ đã chạy đúng, sinh bộ chính:

```powershell
docker compose run --rm generator offline --config configs/full_100gb.json --out /data/full
```

Profile này ghi Parquet không nén (`NONE`) và dừng khi **cả hai** điều kiện đúng:
có tối thiểu 2 triệu đơn và tổng file nguồn đạt tối thiểu 100GB thực tế.
2 triệu là mức tối thiểu, không phải số đơn đủ tạo 100GB. Generator sẽ tiếp tục
sinh các đơn mới, ID mới, cho đến khi đạt dung lượng. Không thêm chuỗi vô nghĩa
để tăng kích thước, không nhân bản toàn bộ bộ dữ liệu để đủ chỉ tiêu.

Nếu bị dừng, chạy lại cùng lệnh với `--resume`:

```powershell
docker compose run --rm generator offline --config configs/full_100gb.json --out /data/full --resume
```

Hoàn tất rồi kiểm tra và upload:

```powershell
docker compose run --rm generator validate --out /data/full --memory-limit 2GB
docker compose run --rm generator upload --out /data/full --prefix synthetic/full
```

Điều kiện nộp phần volume là `manifest.json` và kết quả kiểm tra thực tế có
`physical_source_bytes >= 100000000000`, không phải chỉ chụp cấu hình
`target_gb: 100`. [docs/large_data.md](docs/large_data.md) giải thích disk, RAM,
checkpoint và giới hạn của bộ mô phỏng.

## Đọc code theo thứ tự

1. `configs/smoke.json`: bạn muốn sinh bao nhiêu và chèn lỗi với tỷ lệ nào.
2. `model.py`: đọc `customer()`, `customer_changes()`, `product()`, sau đó `make_order()`.
3. `schemas.py`: so sánh kiểu dữ liệu với các dictionary Python vừa tạo.
4. `offline.py`: theo dõi vòng lặp mỗi lô, chèn duplicate, ghi file, commit checkpoint.
5. `validate.py`: xem cách kiểm tra bằng dữ liệu đọc lại từ Parquet.
6. `streaming.py`: phân biệt event time, thời điểm đến mô phỏng và đồng hồ phát Kafka.
7. `storage.py`: theo dõi việc upload nguồn và ghi `_READY.json` sau cùng.

## Kiểm thử và phạm vi xác minh

```powershell
docker compose run --rm --no-deps -u 0 --entrypoint sh -v "${PWD}:/src:ro" generator -c "pip install -q pytest; cp -r /src/edai_generator /src/pipelines /src/spark_jobs /src/tests /src/configs /tmp/ && cd /tmp && python -m pytest -q tests"
```

Lệnh chép code hiện tại vào container vì một số test (`test_validate_zone`, `test_datahub_emit`) cần `spark_jobs`,
thư mục không có trong image generator.

Xem [docs/validation_status.md](docs/validation_status.md) để biết những gì đã chạy
thật trong môi trường bàn giao. Chạy unit test thành công không tự chứng minh
Kafka/MinIO đang hoạt động hoặc dữ liệu đã đạt 100GB.

## Tài liệu chi tiết

- [Hướng dẫn chạy dự án từ đầu đến cuối](docs/run_guide.md)
- [Plan / Roadmap toàn dự án](docs/PLAN.md)
- [Rubric gốc (trích từ workbook)](docs/rubric_raw.txt)
- [Domain, bảng và grain](docs/domain.md)
- [Data contracts, lỗi và thời gian streaming](docs/data_contracts.md)
- [Đối chiếu rubric và bằng chứng nộp bài](docs/rubric_mapping.md)
- [Windows, môi trường Python và tái sử dụng nền móng](docs/run_windows.md)
- [Sửa lỗi 401 khi tải image MinIO (chuyển sang Silo)](docs/minio_image_fix.md)
- [Chạy bộ lớn và tiếp tục khi gián đoạn](docs/large_data.md)
- [Lịch sử khách hàng (SCD2) và profile dữ liệu ML](docs/customer_history_and_ml.md)
- [Docker multi-stage và cách đo kích thước](docs/docker_optimization.md)
- [Phạm vi kiểm thử](docs/validation_status.md)
- [Đặc tính dữ liệu sau khi sinh (skew, cardinality, duplicate, schema)](docs/data_characteristics.md)
- [Thiết kế schema, ERD và quy ước đặt tên](docs/schema_design.md)
- [DP1: nguồn → Bronze](docs/pipeline_01_bronze.md)
- [DP2: Bronze → Silver bằng Spark](docs/pipeline_02_silver.md)
- [DP2/DP3: Silver → Gold](docs/pipeline_03_gold.md)
- [Spark: schema evolution, khử trùng và các vấn đề offline](docs/spark_offline_problems.md)
- [Spark: baseline → tối ưu skew (Spark UI)](docs/spark_optimization.md)
- [Orchestration: 3 pipeline trên Airflow](docs/pipeline_04_airflow.md)
- [Streaming: Spark Structured Streaming](docs/pipeline_05_stream.md)
- [Feature table `feat_`](docs/pipeline_06_features.md)
- [Flink: late arrival, khử trùng, window](docs/pipeline_07_flink.md)
- [Data governance: DataHub lineage và assertions](docs/data_governance.md)
- [Tối ưu lưu trữ: lakehouse và warehouse](docs/data_storage.md)
- [Novel ideas: Apache Iceberg và dbt](docs/novel_ideas.md)
- [Tài liệu kỹ thuật tham khảo](docs/sources.md)

EDAI-2:

- [Kế hoạch: tóm tắt](docs/plan/00-executive-summary.md), [phân tích yêu cầu](docs/plan/01-requirement-analysis.md),
  [kiến trúc mục tiêu](docs/plan/03-target-architecture.md), [roadmap](docs/plan/13-implementation-roadmap.md),
  [ma trận truy vết](docs/plan/16-requirement-traceability-matrix.md)
- [Trạng thái từng task](docs/AUTONOMOUS_EXECUTION_STATUS.md)
- [Hạ tầng: k3d local, NGINX/HTTPS, Terraform và Ansible trên AWS](docs/edai2/infrastructure.md)
- [Bảo mật: secret, gateway, NetworkPolicy, sandbox](docs/edai2/security.md)
- [Nền tảng LLM: llm-d, LoRA, LLM gateway, benchmark, A/B](docs/edai2/llm_platform.md)
- [Pipeline RAG và governance trên DataHub](docs/edai2/rag_pipeline.md)
- [Feature store: materialize tăng dần, streaming push](docs/edai2/feature_store.md)
- [Nền tảng ML: MLflow, KFP, promotion, KServe](docs/edai2/ml_platform.md)
- [MCP server, Web API, test, MCP gateway, load test](docs/edai2/mcp_services.md)
- [Nền tảng agent: kagent, sandbox, KEDA, A2A, fleet, agentregistry](docs/edai2/agent_platform.md)
- [CI/CD bằng Jenkins](docs/edai2/cicd.md)
- [Observability: metric, log, trace, telemetry agent, A/B agent](docs/edai2/observability.md)
- [Novel ideas: cổng Ragas, Chaos Mesh](docs/edai2/novel-ideas.md)

Final:

- [Drift theo cấu hình và bảng label](docs/final/data_drift.md)
- [Notebook, train nhiều node, version dữ liệu](docs/final/ml_training.md)
- [Hai Web API: dự đoán theo mã khách và phát hiện drift](docs/final/web_api.md)
- [DAG kiểm drift và tự train lại](docs/final/drift_retrain.md)
- [CI/CD của DP1, DP2, DP3 và drift-api](docs/final/cicd.md)
- [Service mesh và A/B test model](docs/final/mesh_ab.md)
- [Design pattern và thiết kế mức thấp của phần ML](docs/final/design.md)
- [Novel ideas: TreeSHAP, Schemathesis](docs/final/novel_ideas.md)

## Lưu ý phiên bản 1.1

Dùng thư mục output mới nếu đã chạy bản 1.0. Fingerprint có phiên bản code; resume giữa hai phiên bản sẽ bị từ chối để tránh trộn dữ liệu. Các profile 100GB và ML phục vụ hai mục đích khác nhau: benchmark khối lượng và luyện chia tập theo thời gian. Đọc [docs/customer_history_and_ml.md](docs/customer_history_and_ml.md).
