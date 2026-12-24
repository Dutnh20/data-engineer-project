# Trạng thái thực thi roadmap EDAI-2

Nguồn: [docs/plan/13-implementation-roadmap.md](plan/13-implementation-roadmap.md). Chỉ `VERIFIED` mới tính là xong.
Trạng thái: NOT_STARTED, IN_PROGRESS, WAITING_FOR_USER, BLOCKED, IMPLEMENTED, TESTING, VERIFIED, FAILED.
Cập nhật lần cuối: 2026-12-24.

## Trạng thái máy và cluster (để phiên sau tiếp tục)

- Docker Desktop, WSL và Ollama chỉ bật khi làm việc; cuối phiên dừng hết (`k3d cluster stop edai`, Compose stop,
  `wsl --shutdown`).
- Disk Docker đã compact ngày 2026-12-21; D: còn 7–15 GB trống tuỳ pagefile của Windows (nở tới 17 GB; disk ảo 118 GB). Watchdog dừng node nếu D: < 4 GB.
- RAM là giới hạn chính: VM 11,7 GB không chạy nổi mọi thứ cùng lúc. Đang để 0 replica: KFP, MLflow, agentregistry,
  `llm-d-router-epp`, Elasticsearch + Kibana và monitoring (cách bật lại: [observability.md](edai2/observability.md) mục 5),
  `kagent-tools`. `kserve-controller-manager` phải chạy: thiếu nó thì pod predictor không tạo lại được.
  Mỗi MCP server 1 replica, predictor `minReplicas: 1`. `k3s server` phình dần (3,6 GB sau 19 giờ): khởi động lại node
  để trả RAM.
- Cũng đang tạm về 0 replica từ T64 để có RAM. Số replica cần trả lại: monitoring (operator, Grafana, kube-state-metrics,
  Prometheus, Alertmanager: 1), keda (3 deployment: 1), ate-system (`ate-api-server`, `ate-idp-server`: 2; các deployment còn lại: 1),
  kagent (controller, default, ui: 1; `wp-coordinator`, `wp-specialists`: 2), tracing (`jaeger`: 1).
- 2026-12-22: pagefile đã chuyển sang C:, vhdx compact còn 124,4 GB, D: trống khoảng 24 GB trước T30. PVC cache của vLLM
  có thêm base bf16 (khoảng 8 GB) cho lần train lại.
- 2026-12-23 (T54): vhdx 144,7 GB, D: còn khoảng 3,2 GB. Đã xoá trọng số bf16 trong PVC cache của vLLM (train lại thì Hugging Face tải
  lại) và image không tag trong containerd, rồi fstrim: bên trong còn 9,5 GiB chỗ đã trim; ghi thử 500 MB không làm vhdx to thêm.
  Watchdog đặt ở 2,5 GB. Muốn D: có lại chỗ thì phải compact vhdx (cần UAC).
- 2026-12-24 (rà soát code, đợt 1): `feat_customer_orders.py` từ chối dùng lại `feat_version` khi khác số snapshot hoặc bước ngày;
  `unique_customers` đếm theo `customer_id` (smoke: 4.651 -> 4.515); `install.sh agents` giữ prompt production; Airflow giữ
  `edai_feat_version` qua lần khởi động lại. Mặc định mới là `gold_v5`/`feat_v5`, đã chạy DP1 -> DP3 thật trên Airflow.
  `cluster.sh agents` bật KEDA lại 1 replica; đã trả về 0.
- 2026-12-24 (rà soát code, đợt 2 và mục 12): sửa xong mục 4-10 và 12 (commit 2e920e9, 1d943ff); kết quả CI:
  [jenkins_review_batch2.txt](edai2/evidence/jenkins_review_batch2.txt). Khi thử hủy build tìm thêm một lỗi: Jenkins cắt rollback
  sau 15 giây (Stop) hoặc 60 giây (quá giờ), đã sửa. Biến Airflow: `edai_rag_image` = `rag-tasks:1d943ff38dfe`,
  `edai_feast_image` = `feature-repo:1d943ff38dfe`; predictor `purchase-model:1d943ff38dfe-v12`, alias production v12. UI trên VM ops
  chỉ vào được qua SSH tunnel (security group chỉ mở cổng 22).
- 2026-12-24 (ổ D:): 3,1 -> 13,7 GB trống nhờ `ctr -n k8s.io content prune references` trong node k3d (9,6 GB lớp nén), GC registry và
  compact vhdx; chạy lại cả bảy job và compact lần nữa thì còn 7,6 GB. Bật registry (`edai-ci`) sau cluster: registry chiếm IP cũ của node
  thì k3s dừng với lỗi "NodeIPs changed for the node".
- Bật lại sau khi dừng: Docker Desktop -> `docker compose -p edai-synthetic start minio feast-pg` -> `k3d cluster start edai`
  (treo thì kill k3d.exe khi node Ready) -> unseal Vault (đoạn unseal của `cluster.sh base`) -> `docker compose -p edai-ci start`
  -> Langfuse: `postgres`, `redis`, `clickhouse`, `langfuse-web` (web cần ClickHouse lúc khởi động; sau đó dừng ClickHouse
  được) -> `cluster.sh link` -> xoá pod `Unknown` của llm-server.
- Langfuse (`edai-langfuse`): `cluster.sh langfuse`; tắt bằng `docker compose -p edai-langfuse stop`. Khi chỉ cần prompt thì
  để chạy web, Postgres và Redis.
- AWS: chỉ còn bootstrap, budget, network, iam, registry, storage (EKS và VM đã gỡ).
- Jenkins (`edai-ci`): bật lại bằng `cluster.sh jenkins`, tắt bằng `docker compose -p edai-ci stop`.
- Job streaming push (T56): container `edai-stream-push` do Jenkins tạo, cần Kafka và feast-server (`cluster.sh stream`).
  Tắt bằng `docker stop edai-stream-push`; bật lại bằng `docker start edai-stream-push` hoặc Build Now job `stream-features`.
  Trong T56 đã đặt `llm-server` và rag-mcp về 0 replica để có RAM; T63 cần bật lại cả hai.
- 2026-12-23 (T63): swap của WSL đã chuyển sang C: (`.wslconfig` swapFile=C:\\wsl\\swap.vhdx, bản cũ `.wslconfig.bak-swap`), D: còn khoảng 6,5 GB.
  Đang tạm tắt để có RAM: feature-mcp, ml-mcp, a2a-delegate (0 replica; trả về 1, 1, 2), Kafka, feast-server, `edai-stream-push`.
  Đang chạy: llm-server, rag-mcp, Airflow, Jenkins.
- 2026-12-23 17:32 (sau T65): watchdog dừng node k3d, D: còn 2,2 GB (`docker_data.vhdx` 162,4 GB). Commit T65 chạm đường dẫn của cả 4 job nên Jenkins chạy 4 build cùng lúc; đã dừng cả 4 (ABORTED), trả Variable `edai_rag_image` về `rag-tasks:4a25487834cd` (online store vẫn 444 chunk, Parquet offline không bị ghi vì MinIO từ chối), tạm dừng Jenkins (`edai-ci`) và Airflow. Đã xử lý: xoá build cache (11,7 GB) và image tag `2c840f2324a6` của build bị dừng (2,7 GB), fstrim, compact vhdx (UAC, 151,5 -> 142,4 GiB): D: còn 11 GB. Đã bật lại node, Vault (unseal), Jenkins, Airflow; 43 pod Running. `edai-stream-push` đang dừng với restart=no (Kafka tắt); khi bật Kafka lại thì `docker update --restart=on-failure:5 edai-stream-push` rồi `docker start`.
- 2026-12-23 (chạy lại CI cho commit 3ecfbf9): `rag-pipeline` #8 xanh toàn bộ (Ragas 0.99/1.0); Variable `edai_rag_image` =
  `rag-tasks:3ecfbf99cfd9`. `coordinator` #6–#8 trượt golden check vì MCP tool timeout do thiếu RAM (Windows còn 0,7 GB,
  refault 157–564 MB/s), rollback chạy đúng; data-agent và stream-features không chạy lại. Chi tiết:
  [jenkins_rerun_t65.txt](edai2/evidence/jenkins_rerun_t65.txt). Đã xoá bản local image cũ (registry còn giữ) và compact lần nữa:
  vhdx 143,6 GiB, D: còn khoảng 8 GB. Cache build hiện chỉ còn cho image RAG: job khác build lại từ đầu (data-agent khoảng 11 GB).
  Sau khi chạy: ml-mcp và a2a-delegate trả về 0 replica như trước, Langfuse tắt.
- 2026-12-23 23:30 (T57): vhdx 148 GB sau hai lần compact, D: còn khoảng 3,8 GB. Mỗi lần build image mới ghi khoảng 2–4 GB (Docker, registry
  và k3d mỗi nơi một bản), nên phải có ít nhất 5 GB trống trước khi chạy CI. Predictor đang là `purchase-model:b9eafb2ab818-v10`, alias
  production v10. Số replica đã trả lại như trước T57 (KFP, MLflow 0). Đã xoá bản local thừa của `rag-eval:3ecfbf99cfd9`,
  `feature-mcp:4a25487834cd` (registry còn) và `edai/purchase-model:6`.
- `llm-server` (vLLM) chạy trên GPU, dùng 6,6/8 GB VRAM. Tắt bằng `kubectl -n llm scale deploy/llm-server --replicas=0` trước khi bật Ollama.
- Khởi động lại: Docker Desktop → `docker compose -p edai-synthetic start minio feast-pg` →
  `k3d cluster start edai` (treo thì kill k3d.exe khi node Ready) → `cluster.sh base` (unseal Vault) → `cluster.sh link`
  → xoá pod MCP đang CrashLoop. Agent dùng vLLM qua gateway (T34); chỉ nhánh B của A/B (`data-agent-b`) còn cần Ollama.

## Bảng task

| ID | Task | Trạng thái | Phụ thuộc | Triển khai / lệnh | Kiểm chứng / bằng chứng | Blocker | Việc tiếp theo |
|---|---|---|---|---|---|---|---|
| T01 | Truy cập cloud, domain | VERIFIED | — | Thay GCP bằng AWS (profile `edai`, ap-southeast-2); domain `edaidu.duckdns.org`, `cluster.sh domain` | Đã kiểm kết nối AWS; [public_domain_v1.txt](edai2/evidence/public_domain_v1.txt): chứng chỉ Let's Encrypt, 401/403/200 | — | Chạy lại `cluster.sh domain` trước 2027-03-24 để gia hạn |
| T02 | Commit bản nháp | VERIFIED | — | — | git log | — | — |
| T03 | Chốt version | VERIFIED | — | [infrastructure.md](edai2/infrastructure.md) mục 1–3 | — | — | — |
| T04 | Terraform apply | VERIFIED | T01 | `infra/aws/tf.sh <module> apply` (bootstrap → budget → network → iam, registry, storage → eks → vm) | [aws_terraform_v1.txt](edai2/evidence/aws_terraform_v1.txt): plan lại 7 module `No changes`, 2 node EKS Ready | — | Đã gỡ `vm`, `eks` lúc 22:52 ngày 22/12; apply lại khoảng 15 phút khi cần |
| T05 | Ansible VM (Jenkins, Vault, Langfuse) | VERIFIED | T04 | `infra/ansible/run.sh -i inventory/aws.yml playbooks/ops.yml` | [aws_ops_vm_v1.txt](edai2/evidence/aws_ops_vm_v1.txt): `failed=0`, Vault awskms tự unseal; ảnh [Jenkins](edai2/evidence/aws_jenkins_v1.png), [Vault](edai2/evidence/aws_vault_v1.png), [Langfuse](edai2/evidence/aws_langfuse_v1.png) | Job `base-check` trên cloud đỏ cho tới khi push nhánh | — |
| T06 | Nạp secret vào Vault | VERIFIED | T05 | Local: `cluster.sh`; cloud: role `vault` (Kubernetes auth cho ESO trên EKS, `secret/edai/grafana`) | [aws_ops_vm_v1.txt](edai2/evidence/aws_ops_vm_v1.txt): `vault kv list secret/edai` = grafana, langfuse; ESO trên EKS `SecretSynced` | Path khác tạo khi dịch vụ dùng nó lên EKS | — |
| T07 | Nền cluster | VERIFIED | — | `cluster.sh base`, `install.sh base` | [cluster_base_local_v1.txt](edai2/evidence/cluster_base_local_v1.txt) | — | Cloud làm cùng T04 |
| T08 | DNS, TLS, route Grafana | VERIFIED (local) | T07 | `cluster.sh routes` | [ingress_https_v1.txt](edai2/evidence/ingress_https_v1.txt) | Cloud cần domain (T01) | — |
| T09 | Logs (ECK, Fluent Bit, Kibana) | VERIFIED (local) | T07 | `infra/k8s/observability/`, `infra/helm/values/fluent-bit.yaml`, `cluster.sh observability` | [observability_v1.txt](edai2/evidence/observability_v1.txt): mọi namespace có log, quyền tối thiểu; [ảnh](edai2/evidence/kibana_ui_v1.png) | Kibana tắt khi không xem (RAM) | — |
| T10 | Traces (OTel, Jaeger) | VERIFIED (local) | T09 | `infra/helm/values/{otel-collector,jaeger}.yaml`, `cluster.sh obs-check` | [observability_v1.txt](edai2/evidence/observability_v1.txt); [ảnh](edai2/evidence/jaeger_trace_v1.png) | Chặng `atenet-egress` không gửi span (chart Substrate 1.0.0) | — |
| T11 | MinIO | VERIFIED (local) | — | Compose MinIO, nối vào cluster bằng `cluster.sh link` | MLflow, KFP, RAG dùng được | Bản cloud gộp vào Bước 7 (S3/EKS) | — |
| T12 | PostgreSQL + pgvector | VERIFIED (local) | — | Compose `feast-pg`, `cluster.sh link` | Feast online store chạy (T17–T20) | Bản cloud gộp vào Bước 7 | — |
| T13 | Kafka | VERIFIED (local) | — | Compose Kafka | [stream_push_e2e_v1.json](edai2/evidence/stream_push_e2e_v1.json) | Bản cloud gộp vào Bước 7 | — |
| T14 | Airflow | VERIFIED (local) | — | Compose Airflow, các DAG RAG và materialize | T18, T19 | Bản cloud gộp vào Bước 7 | — |
| T15 | DataHub | VERIFIED (local) | — | Compose DataHub | [datahub_rag_governance_v1.json](edai2/evidence/datahub_rag_governance_v1.json) | Bản cloud gộp vào Bước 7 | — |
| T16 | Sinh corpus RAG | VERIFIED | — | commit e713377, `tests/test_rag_corpus.py` | Test qua | — | — |
| T17 | Feast repo | VERIFIED | T12 | `feature_repo/` | [feature_store.md](edai2/feature_store.md) | — | — |
| T18 | DAG RAG | VERIFIED | T16, T17 | `pipelines/rag/` | [rag_report_v1.json](edai2/evidence/rag_report_v1.json) | — | — |
| T19 | DAG materialize | VERIFIED | T17 | DAG `edai_feast_materialize` | [feast_materialize_runs_v1.json](edai2/evidence/feast_materialize_runs_v1.json) | — | — |
| T20 | Stream push | VERIFIED | T17 | stream-push | [stream_push_e2e_v1.json](edai2/evidence/stream_push_e2e_v1.json) | — | — |
| T21 | Governance | VERIFIED | T15 | DataHub | [datahub_rag_governance_v1.json](edai2/evidence/datahub_rag_governance_v1.json) | — | — |
| T22 | MLflow | VERIFIED | T07 | `install.sh ml` | [mlflow_local_v1.txt](edai2/evidence/mlflow_local_v1.txt) | — | — |
| T23 | KFP | VERIFIED | T07 | `install.sh ml` | [kfp_local_v1.txt](edai2/evidence/kfp_local_v1.txt) | — | Đang scale 0 vì RAM |
| T24 | Pipeline huấn luyện | VERIFIED | T23 | `ml/pipelines/` | [kfp_training_v1.txt](edai2/evidence/kfp_training_v1.txt) | — | — |
| T25 | Promotion | VERIFIED | T24 | `ml/promotion.py` | [mlflow_promotion_v1.txt](edai2/evidence/mlflow_promotion_v1.txt) | — | — |
| T26 | KServe | VERIFIED | T25 | `cluster.sh serve` | [kserve_serving_v1.txt](edai2/evidence/kserve_serving_v1.txt) | — | — |
| T27 | llm-d router + vLLM (Qwen3-4B FP8) | VERIFIED (local) | T03 | `infra/helm/values/llm-d-router.yaml`, `infra/local/values/llm-*.yaml`, `helm/llm-server`, `install.sh llm-serve`, `cluster.sh llm`, `loadtest/llm_router_check.sh`, [llm_platform.md](edai2/llm_platform.md) | [llm_router_v1.txt](edai2/evidence/llm_router_v1.txt): /v1/models và 3 lần chat qua router trả 200 (0,31–0,75 s), gọi tool được | GPU 8 GB chỉ đủ một model: đang chạy vLLM thì Ollama không có chỗ | T28 (LoRA) cần secret `edai/llm-s3` trong Vault |
| T28 | Nạp LoRA vào vLLM | VERIFIED (local) | T27, T30 | `helm/llm-server` (init `fetch-adapters`, `--enable-lora`), `loadtest/llm_lora_check.sh` | [llm_lora_serve_v1.txt](edai2/evidence/llm_lora_serve_v1.txt): `/v1/models` có 2 adapter; khớp gold base 1/6, v1 4/6, v2 6/6 | — | T33 |
| T29 | LLM gateway (key, rate limit, PII 451) | VERIFIED (local) | T27, T06 | `infra/k8s/llm/agentgateway.yaml` (backend = router llm-d), `cluster.sh llm` (khoá vào Vault), `loadtest/llm_gateway_check.sh`, [llm_platform.md](edai2/llm_platform.md) mục 2 | [llm_gateway_v1.txt](edai2/evidence/llm_gateway_v1.txt): 200 / 401 / 451 / 429 | Secret `llm-clients` cần `secret/edai/warehouse-reader` (T31, T33) | T34 |
| T30 | Train LoRA v1/v2 | VERIFIED (local) | T11 | `cluster.sh lora` (QLoRA, `infra/local/k8s/train-lora.yaml`) | [llm_lora_train_v1.txt](edai2/evidence/llm_lora_train_v1.txt): loss v1 1,51→0,098, v2 1,32→0,00045; adapter ở `s3://llm/adapters/` | — | T28 |
| T31 | Benchmark | VERIFIED (local) | T28 | `infra/local/k8s/bench.yaml`, `infra/local/values/llm-server-baseline.yaml`, `cluster.sh llm-bench` | [llm_bench_v1.txt](edai2/evidence/llm_bench_v1.txt): 16 đồng thời 400 so với 102 token/s, TTFT 1,26 s so với 14,9 s; đo lại lệch < 1 % | 1 GPU: so cấu hình tối ưu (prefix caching + KV fp8) với cấu hình gốc thay vì 1 với 2 replica | Đo khi đã tạm dừng monitoring/MCP/tracing (đọc lại trang trung vị 14 MB/s) |
| T32 | Telemetry LLM | VERIFIED (local) | T29 | `infra/k8s/llm/llm-telemetry-dashboard.json`, `scripts/dashboard_check.py`, [llm_platform.md](edai2/llm_platform.md) mục 4 | [llm_telemetry_v1.txt](edai2/evidence/llm_telemetry_v1.txt): 15/18 truy vấn có dữ liệu; [ảnh](edai2/evidence/llm_dashboard_v1.png). Sau T33: 18/18 ([llm_ab_v1.txt](edai2/evidence/llm_ab_v1.txt)) | — | — |
| T33 | A/B LLM | VERIFIED (local) | T29, T30 | `cluster.sh llm-ab` (`infra/local/k8s/ab-eval.yaml`, `llm/ab_eval.py`) | [llm_ab_v1.txt](edai2/evidence/llm_ab_v1.txt): v1 80 %, v2 100 % khi chạy SQL thật, cả hai nhánh có traffic, metric lên PushGateway; [ảnh](edai2/evidence/llm_dashboard_ab_v1.png) | Warehouse local chỉ có 1 ngày dữ liệu | — |
| T34 | ModelConfig toàn cục | VERIFIED (local) | T29, T44 | `infra/k8s/llm/kagent-modelconfig.yaml`, `modelConfig: edai-default` trong `infra/k8s/agents/{data-agent,ml-rag-agent,coordinator}.yaml`, nhãn namespace `kagent`, [llm_platform.md](edai2/llm_platform.md) mục 3 | [llm_modelconfig_v1.txt](edai2/evidence/llm_modelconfig_v1.txt): câu hỏi mẫu 5/5, 4/4, 3/3 qua vLLM; metric `client="kagent"` | — | — |
| T35 | Khung service | VERIFIED | — | `services/common/` | [mcp_services.md](edai2/mcp_services.md) | — | — |
| T36 | feature-mcp | VERIFIED | T17 | `services/feature-mcp/` | mcp_services.md mục 2 | — | — |
| T37 | rag-mcp | VERIFIED | T18 | `services/rag-mcp/` | [rag_mcp_golden_v1.json](edai2/evidence/rag_mcp_golden_v1.json) | — | — |
| T38 | ml-mcp | VERIFIED | T26 | `services/ml-mcp/` | [ml_mcp_live_v1.txt](edai2/evidence/ml_mcp_live_v1.txt) | — | — |
| T39 | Helm, rolling update | VERIFIED | T36–T38 | `helm/mcp-server/` | [mcp_helm_rollout_v1.txt](edai2/evidence/mcp_helm_rollout_v1.txt) | — | — |
| T40 | Test (coverage, mutation) | VERIFIED | T35–T38 | `scripts/mutation_changed.sh` | [mutation_v1.txt](edai2/evidence/mutation_v1.txt) | — | — |
| T41 | Locust | VERIFIED | T42 | `loadtest/locustfile.py` | [locust_sla.html](edai2/evidence/locust_sla.html) | — | — |
| T42 | Web API HTTPS | VERIFIED (local) | T08, T39 | `cluster.sh routes` | [ingress_https_v1.txt](edai2/evidence/ingress_https_v1.txt) | — | — |
| T43 | MCP gateway | VERIFIED | T39 | `infra/k8s/mcp/gateway.yaml` | [mcp_gateway_v1.txt](edai2/evidence/mcp_gateway_v1.txt) | — | — |
| T44 | kagent 1.x + Substrate | VERIFIED (local) | T07 | `cluster.sh kagent` (thêm guest image), `cluster.sh sandbox-check` | [sandbox_egress_v1.txt](edai2/evidence/sandbox_egress_v1.txt), [agent_platform.md](edai2/agent_platform.md): 8/8 kiểm tra egress R20 PASS | — | — |
| T45 | Agent 1 (Data/RAG) | VERIFIED (local) | T43, T44, T34 | `infra/k8s/agents/data-agent.yaml`, `cluster.sh golden data-agent` | [agents_golden_v1.txt](edai2/evidence/agents_golden_v1.txt): 5/5 | Trace: `cluster.sh trace-check` | Prompt từ Langfuse: T54 |
| T46 | Agent 2 (ML + RAG) | VERIFIED (local) | T45 | `infra/k8s/agents/ml-rag-agent.yaml`, `cluster.sh golden ml-rag-agent` | [agents_golden_v1.txt](edai2/evidence/agents_golden_v1.txt): 4/4, có câu dùng cả 3 tool | — | — |
| T47 | Coordinator + A2A gateway | VERIFIED (local) | T45, T46 | `services/a2a-delegate/`, `infra/k8s/agents/{a2a-gateway,coordinator}.yaml`, `cluster.sh a2a-check` | [agents_golden_v1.txt](edai2/evidence/agents_golden_v1.txt): 3/3; [a2a_gateway_v1.txt](edai2/evidence/a2a_gateway_v1.txt): 9/9 | Hai chặng A2A trong một trace: [observability_v1.txt](edai2/evidence/observability_v1.txt) | — |
| T48 | KEDA | VERIFIED (local) | T44 | `infra/k8s/agents/worker-pools.yaml`, `cluster.sh agents`, `cluster.sh scale-check` | [keda_scale_v1.txt](edai2/evidence/keda_scale_v1.txt): cả hai pool 2 → 4 → 2; `a2a-delegate` hỏi lại khi worker bị rút giữa chừng | — | — |
| T49 | Warm-up, fleet | VERIFIED (local) | T48 | `cluster.sh fleet-check` | [fleet_v1.txt](edai2/evidence/fleet_v1.txt): 20 phiên / tối đa 6 worker; lạnh 2,80 s, ấm 0,35 s | — | — |
| T50 | agentregistry | VERIFIED (local) | T45 | `infra/agentregistry/`, `infra/helm/values/agentregistry.yaml`, `cluster.sh registry` | [agentregistry_v1.txt](edai2/evidence/agentregistry_v1.txt): 4 MCP server, 3 agent; UI 401/401/200 | — | Đăng tự động từ CI: T54, T55 |
| T51 | Route kagent UI | VERIFIED (local) | T08, T44 | VirtualServer `agents` (`cluster.sh routes`), `loadtest/agents_ui_check.py` | [agents_ui_v1.txt](edai2/evidence/agents_ui_v1.txt): 401/401/200; chat qua UI trong Edge PASS; 300 request → 116 × 200, 184 × 429 | — | — |
| T52 | Jenkins nền | VERIFIED (local) | T05 | `infra/ansible/roles/jenkins/files/`, `infra/local/jenkins/`, `cluster.sh jenkins`, [cicd.md](edai2/cicd.md) | [jenkins_base_v1.txt](edai2/evidence/jenkins_base_v1.txt): đọc Vault có che, đẩy/kéo image, quyền đúng phạm vi, tự chạy khi có commit | Bản VM cần T04, T05 | — |
| T53 | CI/CD RAG | VERIFIED (local) | T52, T18 | `jenkins/rag-pipeline.Jenkinsfile`, `jenkins/rag_smoke.py`, Variable `edai_rag_image` | [jenkins_rag_pipeline_v1.txt](edai2/evidence/jenkins_rag_pipeline_v1.txt): build 1 (tự chạy theo commit) smoke trượt, trả image cũ và chạy lại DAG; build 2 xanh 119 s | Airflow trên Docker của máy: Jenkins dùng `docker exec` | Build đầu chậm 6 phút (LF/CRLF làm trượt cache lớp torch) |
| T54 | CI/CD MCP + agent | VERIFIED (local) | T52, T45 | `jenkins/agent.Jenkinsfile`, `jenkins/langfuse_prompt.py`, `cluster.sh langfuse` | [jenkins_data_agent_v1.txt](edai2/evidence/jenkins_data_agent_v1.txt): build 4 (tự chạy theo commit) golden 4/5 -> helm rollback; build 6 prompt v2 sai -> rollback MCP + prompt; build 7 prompt v3 xanh, sha256 cluster = Langfuse | Langfuse trên Compose của máy; tạm dừng worker/ClickHouse/silo khi CI chạy (RAM) | Golden phụ thuộc RAM: máy thrash thì tool timeout 2 s |
| T55 | CI/CD coordinator | VERIFIED (local) | T54 | `jenkins/agent.Jenkinsfile` (job `coordinator`), policy `a2a-delegate-timeout` | [jenkins_coordinator_v1.txt](edai2/evidence/jenkins_coordinator_v1.txt): build 1 (tự chạy theo commit) và 2 trượt golden -> helm rollback; build 3 xanh; build 4 prompt v2 từ Langfuse xanh, sha256 cluster = Langfuse | Sửa timeout 10 s của MCP gateway cho a2a_delegate | Golden phụ thuộc RAM |
| T56 | CI/CD stream jobs | VERIFIED (local) | T52 | `jenkins/stream-features.Jenkinsfile`, `jenkins/stream-push.sh`, `cluster.sh stream` | [jenkins_stream_features_v1.txt](edai2/evidence/jenkins_stream_features_v1.txt): build 1 (tự chạy theo commit) trượt deploy vì đợi batch đầu tiên; build 2 và 4 xanh, online đúng sau 65 s và 10 s; build 3 và 5 Replay với access key sai -> chạy lại container cũ, smoke tay đúng sau 15 s | Deploy đợi `query_id` thay vì batch | Job chạy trên Docker của máy, chưa phải Deployment trên cluster |
| T57 | CI/CD ML (tùy chọn) | VERIFIED (local) | T52 | `jenkins/ml-model.Jenkinsfile`, job Jenkins `ml-model` | [jenkins_ml_model_v1.txt](edai2/evidence/jenkins_ml_model_v1.txt): #4 xanh, v8 → v10, revision 6; #5 rollback về v10; #6 hủy build vẫn trả alias | — | — |
| T58 | Dashboard Web API | VERIFIED (local) | T36 | `infra/k8s/monitoring/edai-web-api-dashboard.json`, `install.sh mcp` | [dashboards_v1.txt](edai2/evidence/dashboards_v1.txt), [observability.md](edai2/observability.md) | — | — |
| T59 | Dashboard tài nguyên tính toán | VERIFIED (local) | T07 | `infra/k8s/monitoring/edai-compute-dashboard.json`, `install.sh base` | [dashboards_v1.txt](edai2/evidence/dashboards_v1.txt) | — | Hàng GPU thêm ở T32 |
| T60 | Liên kết trace và log | VERIFIED (local) | T09, T10 | `loadtest/trace_check.sh`, `cluster.sh trace-check` | [observability_v1.txt](edai2/evidence/observability_v1.txt): một trace ID tìm ra log của 4 service | — | — |
| T61 | Telemetry agent | VERIFIED (local) | T43, T47, T10 | `infra/k8s/monitoring/edai-agents-dashboard.json`, `install.sh agents` | [agent_telemetry_v1.txt](edai2/evidence/agent_telemetry_v1.txt): 8/8 truy vấn; [ảnh](edai2/evidence/agent_dashboard_v1.png) | — | — |
| T62 | A/B agent | VERIFIED (local) | T47, T61 | `infra/k8s/agents/data-agent-b.yaml`, `loadtest/agent_ab_check.sh`, `cluster.sh ab` | [agent_ab_v1.txt](edai2/evidence/agent_ab_v1.txt): hai lần đo, 30/30 mỗi nhánh, giữ A; [ảnh](edai2/evidence/agent_ab_dashboard_v1.png) | — | Tìm ra và xử lý lỗi scale xuống bỏ dở câu hỏi (T48) |
| T63 | Ragas gate | VERIFIED (local) | T18 | `pipelines/rag/eval/`, stage Ragas gate trong `jenkins/rag-pipeline.Jenkinsfile`, `cluster.sh rag-eval` | [ragas_gate_v1.txt](edai2/evidence/ragas_gate_v1.txt): build 3 xanh (1,0/1,0); build 4 chunk 16/2: validate qua (recall@5 0,96) nhưng cổng trượt (faithfulness 0,78, context recall 0,76) -> rollback; build 5 revert xanh; [novel-ideas.md](edai2/novel-ideas.md) mục 2 | Chunk 64 token không làm điểm tụt trên corpus này, cấu hình xấu là 16 token | Chưa có điểm trên PushGateway/Grafana (monitoring tắt) |
| T64 | Chaos Mesh | VERIFIED (local) | T39, T41 | `infra/k8s/chaos/`, `loadtest/chaos_check.sh`, `cluster.sh chaos` | [chaos_v1.txt](edai2/evidence/chaos_v1.txt): E1–E4 đạt khi có bảo vệ; [novel-ideas.md](edai2/novel-ideas.md) | HTTPChaos không chạy được trên kernel WSL2, E3 dùng NetworkChaos | Sửa NGINX đóng kết nối rảnh khi nạp lại cấu hình |
| T65 | README, docs | VERIFIED | tất cả | README mục EDAI-2 (sơ đồ triển khai + vận hành, kết quả, cách chạy, cấu trúc repo, mục lục), [security.md](edai2/security.md), [scripts/check_docs.py](../scripts/check_docs.py) + `tests/test_check_docs.py`, docstring cho 69 hàm/class và 1 file | `python scripts/check_docs.py`: OK (docstring, link, ảnh); 3 sơ đồ Mermaid render bằng mmdc không lỗi; neo mục lục đúng; test lại sau khi thêm docstring: feature-mcp 46, rag-mcp 27, ml-mcp 58, a2a-delegate 34, common 21, RAG 54, ml 29, predictor 19, feature_repo 21, Langfuse prompt 4 đều qua | Hàm trong file test được miễn docstring (tên test đã nói nó kiểm gì) | T66 |
| T66 | Evidence, RTM | VERIFIED | tất cả | [docs/plan/16](plan/16-requirement-traceability-matrix.md) viết lại: mỗi dòng R02–R57 có task, code, config, tài liệu, test và file bằng chứng thật (bỏ hết đường dẫn `planned`) | 56 dòng, tổng 100 điểm; `check_docs.py` xác nhận mọi link tồn tại; đối chiếu nội dung từng file bằng chứng được dẫn: 54 dòng Done (99 điểm), R43 Partly done | R43: domain công khai cần T01; tầng ứng dụng chỉ chạy trên k3d local (EKS, VM đã gỡ) | T57 (tùy chọn) |

T11–T15: kế hoạch gốc chuyển MinIO, Postgres, Kafka, Airflow, DataHub lên GKE. Ở local các dịch vụ này chạy bằng
Compose và nối vào cluster (đã kiểm qua T17–T26). Phần cloud gộp vào Bước 7 (AWS), cùng T04–T06.

## Ngoài phạm vi EDAI-2 (sheet final, theo dõi riêng)

| Việc | Trạng thái |
|---|---|
| Drift generator + API | NOT_STARTED |
| Notebook | NOT_STARTED |
| Distributed training | NOT_STARTED |
| DVC / lakeFS | NOT_STARTED |
| Knative Eventing | NOT_STARTED |
| Service mesh | NOT_STARTED |
| Low-level design | NOT_STARTED |
