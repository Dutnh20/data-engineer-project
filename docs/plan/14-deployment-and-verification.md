# 14 — Deployment and Verification Plan

## Rules

- **One entry point:** deployment order is one ordered script, `infra/helm/install.sh`, extended phase by phase.
  Every step is idempotent (`helm upgrade --install --atomic`, `kubectl apply`). A failed step can be re-run without cleanup.
- **Verify before moving on:** each service is verified with its health check and smoke test before the next one is deployed.
  Integration tests run when both ends exist.
- **Planned locations:** paths marked `(planned)` do not exist yet (see 12).
- **No secrets in commands.** Every credential comes from Vault through ESO, the Jenkins Vault plugin, or an interactive prompt.

## Deployment order and checks

`<d>` stands for the domain (`NEEDS CLARIFICATION`). All `kubectl` commands assume the `edai-gke` context.

### Step 1 — Cloud and VM (T04–T06)

| # | Service | IaC location | Configuration | Health check | Smoke test | Expected output |
|---|---|---|---|---|---|---|
| 1.1 | GCP base (bootstrap → dns) | `infra/terraform/*` | `terraform.tfvars` per module (project, region, CIDRs, domain) | `tf.sh <m> plan` shows no changes | `gcloud container clusters describe edai-gke` | Status `RUNNING`, 4 node pools |
| 1.2 | VM `edai-ops` | `infra/terraform/vm`, `infra/ansible/playbooks/ops.yml` | `inventory/hosts.yml`, group vars (no secrets) | `docker ps` on the VM: all containers `healthy` | IAP tunnel to 8080 / 8200 / 3000 | Jenkins login page, Vault `sealed=false`, Langfuse UI |
| 1.3 | Vault content | Manual `vault kv put` (values never committed) | Paths in 04 §10 | `vault status` | `vault kv get -field=… secret/edai/grafana` returns a value | Values present |

### Step 2 — Cluster platform (T07–T10)

| # | Service | IaC location | Configuration | Health check | Smoke test | Expected output |
|---|---|---|---|---|---|---|
| 2.1 | Namespaces, StorageClass, CRDs | `infra/k8s/base/`, install.sh | — | `kubectl get crd` lists Gateway API, monitoring, ESO, cert-manager | — | CRDs `Established` |
| 2.2 | External Secrets + store | `infra/k8s/base/secret-store.yaml` | Vault address, Kubernetes auth role | `kubectl get clustersecretstore vault` → `Ready=True` | An ExternalSecret syncs | `SecretSynced` |
| 2.3 | cert-manager + issuers | install.sh, `infra/k8s/ingress/` | `ACME_EMAIL`, `CLUSTER_ISSUER` | Pods Ready | Certificate for `grafana.edai.<d>` | `Ready=True` |
| 2.4 | kube-prometheus-stack, PushGateway | `infra/helm/values/` | Values files | Prometheus targets `up == 1` | Query `up` in Grafana | Targets listed |
| 2.5 | NGINX Ingress | `infra/helm/values/`, `infra/k8s/ingress/` | `INGRESS_IP` | Service has the static IP | `curl -I https://grafana.edai.<d>` | 401 without credentials, 200 with them; 429 under burst |
| 2.6 | ECK, Kibana, Fluent Bit | `infra/k8s/observability/` (planned) | ILM 7 days | Elasticsearch health `green`/`yellow` | Kibana data view `logs-k8s-*` | Logs from `kube-system` |
| 2.7 | OTel Collector, Jaeger | `infra/k8s/observability/` (planned) | OTLP endpoint `otel-collector.tracing:4317` | Collector `/healthz` (port `TO VERIFY`) | Send one test span | Span visible in Jaeger |

### Step 3 — Data services (T11–T15)

| # | Service | IaC location | Configuration | Health check | Smoke test | Expected output |
|---|---|---|---|---|---|---|
| 3.1 | MinIO (Silo) | `infra/k8s/data/` (planned) | Keys from `edai/minio` | `/minio/health/ready` | `mc ls store/` | 5 buckets |
| 3.2 | PostgreSQL + pgvector | `infra/k8s/data/` (planned) | One DB and role per service | CNPG cluster `Cluster in healthy state` | `SELECT extversion FROM pg_extension WHERE extname='vector'` | One row |
| 3.3 | Kafka | `infra/k8s/data/` (planned) | 1 broker, KRaft | Kafka CR `Ready` | Produce/consume 1 message | Same message back |
| 3.4 | Airflow | `infra/helm/values/airflow.yaml` (planned) | Connections from Vault | Scheduler heartbeat | `airflow dags list` | EDAI-1 + new DAGs, no import errors |
| 3.5 | DataHub | `infra/helm/values/datahub*.yaml` (planned) | Sized-down values | GMS `/health` | Ingest one dataset | Dataset visible |

### Step 4 — Feature store and RAG (T16–T21)

| # | Service | IaC location | Configuration | Health check | Smoke test | Integration test | Expected output |
|---|---|---|---|---|---|---|---|
| 4.1 | Feast apply + server | `feature_repo/` (planned) | `feature_store.yaml` rendered from env | Feature server `/health` | `feast feature-views list` | Online read for one customer | 3 feature views; feature JSON |
| 4.2 | RAG corpus | `edai_generator` `rag-corpus` | `corpus_version`, seed | — | `_READY.json` exists | — | Manifest with N documents |
| 4.3 | RAG DAG | `airflow/dags/edai_rag_pipeline.py` (planned) | Embedding model, chunk params | — | Trigger the DAG for the corpus version | Vector query returns a known chunk | `rag_report.json` all checks pass |
| 4.4 | Materialize DAG | `airflow/dags/edai_feast_materialize.py` (planned) | Hourly | — | Two runs | Second run loads only new rows | Row counts in the log |
| 4.5 | Stream push job | `helm/stream-push/` (planned) | Kafka bootstrap, push URL, checkpoint | Pod Ready; streaming query active | Produce one event | Feature visible online ≤ 2 min, then in offline Parquet | Updated `views_1h` |
| 4.6 | Governance | DataHub emit task | Owners, tags | — | — | Lineage raw → chunks → feature view | Lineage graph |

### Step 5 — ML platform (T22–T26)

| # | Service | IaC location | Configuration | Health check | Smoke test | Integration test | Expected output |
|---|---|---|---|---|---|---|---|
| 5.1 | MLflow | `infra/k8s/ml/` (planned) | DB + S3 artefacts | `/health` | Log a test run | — | Run visible |
| 5.2 | KFP | Kustomize (version from T03) | MinIO | UI pods Ready | Hello pipeline | — | Run `Succeeded` |
| 5.3 | Training pipeline | `ml/pipelines/` (planned) | Feature service `purchase_model_v1` | — | Pipeline run | Model + dataset in MLflow; alias set when the gate passes | AUC printed; alias `production` |
| 5.4 | KServe + model | `infra/k8s/ml/` (planned) | Image `edai-purchase-model:<v>` | InferenceService `Ready=True` | `POST /v1/models/purchase-propensity:predict` | `ml-mcp` call matches the direct call | Probabilities in [0, 1] |

### Step 6 — LLM platform (T27–T34)

| # | Service | IaC location | Configuration | Health check | Smoke test | Integration test | Expected output |
|---|---|---|---|---|---|---|---|
| 6.1 | GAIE CRDs + llm-d router | `infra/k8s/llm/` llm-d overlay (planned) | Router chart values from `guides/env.sh` | Router pods Ready; InferencePool accepted | `curl` the router `/v1/models` | — | Model list |
| 6.2 | vLLM model server | Same overlay | Qwen3-4B-Instruct-2507, LoRA modules, cache PVC | `/health` 200 | Chat completion | Adapters listed | `edai-sql-v1`, `edai-sql-v2` present |
| 6.3 | agentgateway LLM routes | `infra/k8s/llm/agentgateway.yaml` (exists, retargeted) | Keys from `edai/llm-api-keys` | Gateway `Programmed=True` | Request with a key | 401 / 429 / 451 negative tests | Status codes as in 08 |
| 6.4 | LoRA, bench, A/B Jobs | `infra/k8s/llm/jobs/` (exist) | `BENCH_CONFIG` | Job `Complete` | — | Bench through the router and through the gateway | `RESULT {...}` lines; pushed A/B metrics |
| 6.5 | kagent ModelConfig | `infra/k8s/llm/kagent-modelconfig.yaml` (exists) | `edai-default` | `Accepted` condition (`TO VERIFY` name) | One agent reply | — | Reply + gateway log with client `kagent` |

### Step 7 — MCP servers and gateways (T35–T43)

| # | Service | IaC location | Configuration | Health check | Smoke test | Integration test | Expected output |
|---|---|---|---|---|---|---|---|
| 7.1 | feature-mcp | `helm/feature-mcp/` (planned) | Feast URL, API keys file | `/readyz` 200 | `GET /v1/users/{id}/features` | MCP `tools/list` through agentgateway | JSON features; 2 tools |
| 7.2 | rag-mcp | `helm/rag-mcp/` (planned) | Embedding model | `/readyz` 200 (model loaded) | `rag_search_chunks` with a golden question | Source chunk in the top 5 | Chunks with scores |
| 7.3 | ml-mcp | `helm/ml-mcp/` (planned) | `KSERVE_URL` | `/readyz` 200 | `ml_predict_purchase` | Same value as a direct KServe call | Probability + model version |
| 7.4 | MCP gateway | `infra/k8s/gateways/` (planned) | Per-agent identity, CEL rules | Route `Accepted` | Allowed call 200 | Denied tool 403; direct pod call blocked by NetworkPolicy | As in 08 |
| 7.5 | `api.` route | `infra/k8s/ingress/` | TLS, API key | Certificate `Ready` | `curl https://api.edai.<d>/v1/...` | Locust run | Valid TLS; HTML report |

### Step 8 — Agent platform (T44–T51)

| # | Service | IaC location | Configuration | Health check | Smoke test | Integration test | Expected output |
|---|---|---|---|---|---|---|---|
| 8.1 | kagent 1.x + Substrate | install.sh step (planned) | External PostgreSQL, snapshot bucket | Controller Ready; WorkerPool workers Ready | Sample agent | Egress outside the allow-list fails | Agent replies inside the gVisor sandbox |
| 8.2 | Agents 1, 2, coordinator | `agents/` (planned) | Prompts from Langfuse | Agent CR `Ready` (`TO VERIFY` condition) | Golden question per agent | Coordinator → two A2A hops; tools via MCP gateway | Answers + traces |
| 8.3 | KEDA ScaledObjects | `agents/keda/` (planned) | Trigger query, min 2 | ScaledObject `Ready` | Load test | Replicas scale up and back to 2 | Replica graph |
| 8.4 | agentregistry | Chart (version from T03) | External PostgreSQL | UI 12121 | `arctl get agents` | Entries for 3 agents and 3 MCP servers | Catalog in the UI |
| 8.5 | kagent UI route | `infra/k8s/ingress/` | Basic auth, rate limit | Certificate `Ready` | Login + chat | — | Chat UI |

### Step 9 — CI/CD, observability, A/B, novel ideas (T52–T64)

Verified through the pipeline runs and dashboards defined in 09, 10 and 11. Expected outputs are listed there.

## Screenshot and evidence checklist by rubric row

All evidence goes to `docs/edai2/evidence/` (planned). File names start with the row ID.

| Row | Evidence |
|---|---|
| R03 | llm-d router and vLLM pods; `/v1/models` output; request through the router |
| R04 | LoRA training log; adapters in MinIO; `/v1/models` listing the adapters |
| R05 | 401 / 429 / 451 responses; agentgateway policy YAML |
| R06 | Benchmark table (baseline vs optimized) and the vLLM dashboard during the run |
| R07 | ModelConfig YAML; an agent reply with the gateway log line showing client `kagent` |
| R08, R21, R26, R41 | Registry UI with the agents and MCP servers; `arctl get` output |
| R09 | Airflow DAG graph and run; `rag_report.json`; vector search result |
| R10 | DataHub lineage graph, assertions, ownership |
| R11 | Two materialize runs with row counts |
| R12 | Event → online value → offline Parquet row |
| R13 | KFP run graph with at least 4 steps |
| R14 | MLflow model versions, dataset inputs, aliases and tags |
| R15 | KServe InferenceService and image tag; `:predict` response |
| R16–R18 | OpenAPI page; probe config; rolling update and atomic rollback with the Locust graph |
| R19, R25 | KEDA ScaledObject; replica graph during load |
| R20 | Sandbox runtime class; denied egress attempt |
| R22 | Agent 2 conversation using 3 tools, with its trace |
| R23 | MCP gateway allowed and denied calls |
| R24 | A2A trace with two hops; blocked direct call |
| R27 | Cold vs warm start table |
| R28–R31 | Coverage report, EP/BVA test IDs, mutmut summary, Hypothesis/CrossHair run |
| R32 | Locust HTML report |
| R33–R36 | Jenkins stage views; masked-secret log line; prompt version match |
| R37–R40 | Grafana, Kibana, Jaeger and kagent UI through `https://…edai.<d>` |
| R42 | 401 without credentials; 429 under burst |
| R43 | Browser certificate details for `api.edai.<d>` |
| R44, R45 | `terraform plan` no-diff; Ansible play recap |
| R46–R51 | Dashboards from 10 |
| R52, R53 | A/B rows and eval summaries |
| R54 | Vault paths (no values), ExternalSecret status, Jenkins Vault credential binding |
| R55 | README and `docs/edai2/` links |
| R56, R57 | Ragas gate runs; chaos results table |

## Teardown and cost control

- The GPU pool scales to 0 when no model is needed (minimum 0).
- `kubectl scale` the vLLM deployment to 0 between sessions. The model cache PVC is kept.
- Terraform `destroy` per module, in reverse order. The state bucket is protected by `prevent_destroy`, and the `Retain` StorageClass keeps data disks.
- The budget alerts from the `budget` module are the safety net.
