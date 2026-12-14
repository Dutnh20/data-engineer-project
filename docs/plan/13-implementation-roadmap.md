# 13 — Implementation Roadmap

## Reading guide

- **Effort** is in person-days and is an `estimate` for one developer who knows the EDAI-1 code. It excludes waiting time such as quota approval or image pulls.
- **Dependencies** list only hard dependencies. A task can start as soon as these are done, even if they are in an earlier phase.
- **Phases** group tasks by dependency, not by calendar. Several lanes run in parallel (see "Parallel lanes").
- Every task ends with evidence for its rubric rows. 16 maps each row to its tasks.

## Phase P0 — Access and baseline

Status on 2026-12-11: T02 and T03 done (results in [docs/edai2/infrastructure.md](../edai2/infrastructure.md)); T01 waits for the user.

| Task ID | Phase | Task | Subtasks | Dependencies | Knowledge Required | Estimated Effort | Deliverable | Acceptance Criteria |
|---|---|---|---|---|---|---|---|---|
| T01 | P0 | GCP access, 2 × L4 quota, domain | Confirm project and billing; request `NVIDIA_L4_GPUS` = 2 in `asia-southeast1` (and the global GPU quota); pick a domain and delegate NS to Cloud DNS | — | GCP IAM, quotas, DNS | 0.5 (+ approval lead time) | Project ID, approved quota, domain | Quota page shows L4 ≥ 2; `dig NS` returns Cloud DNS servers |
| T02 | P0 | Commit drafted work, repo hygiene | Commit Parts A/B and `docs/plan/`; fix `BAT_DAU_O_DAY.md` links; `git add --chmod=+x infra/helm/install.sh`; decide on `Plan_project.md`; ask the user whether to re-run the 100 GB validation | — | Git | 0.5 | Clean branch | `git status` clean; all 30 unit tests pass |
| T03 | P0 | Version and compatibility check | Resolve every `TO VERIFY`: GKE channel offering K8s ≥ 1.37; kagent 1.x install and Substrate; Feast version, pgvector and S3 offline support; agentgateway MCP/A2A metrics and weighted A2A; llm-d `guides/env.sh` chart versions and GAIE CRDs; KEDA, ECK, Jaeger, OTel, CNPG, Strimzi, Airflow, DataHub, MLflow, KFP, KServe, Chaos Mesh, Ragas, mutmut, hypothesis-crosshair | — | Release notes, Helm, OCI registries | 2 | Version table in `docs/edai2/infrastructure.md` | Each item pinned, or turned into a risk with a fallback in 15 |

## Phase P1 — Foundation

| Task ID | Phase | Task | Subtasks | Dependencies | Knowledge Required | Estimated Effort | Deliverable | Acceptance Criteria |
|---|---|---|---|---|---|---|---|---|
| T04 | P1 | Terraform apply | gpu pool `max_node_count` 1 → 2; set the K8s version/channel from T03; apply bootstrap → network → registry → iam → storage → budget → gke → vm → dns | T01, T03 | Terraform, GKE | 1.5 | Cloud resources | `tf.sh <module> plan` shows no diff after apply; `kubectl get nodes` lists the 4 pools (R44) |
| T05 | P1 | Ansible VM | Run `playbooks/ops.yml` through IAP; Vault init and KMS unseal; Jenkins and Langfuse up | T04 | Ansible, Vault | 1 | Configured VM | Jenkins, Vault and Langfuse healthy through an IAP tunnel; screenshots (R45) |
| T06 | P1 | Vault seeding | KV v2 paths from 04 §10 (values entered by hand, never in Git); Kubernetes auth role for ESO | T05 | Vault | 0.5 | Seeded Vault | `vault kv list secret/edai` shows the expected paths (R54) |
| T07 | P1 | Cluster base | Run `infra/helm/install.sh` up to agentgateway: namespaces, CRDs, ESO + store, cert-manager, kube-prometheus-stack, PushGateway, NGINX (static IP) | T04, T06 | Helm, K8s | 1 | Platform releases | All releases `deployed`; ClusterSecretStore `Ready`; ExternalSecrets synced |
| T08 | P1 | DNS, TLS, Grafana route | Wildcard record; ClusterIssuer; Grafana VirtualServer with basic auth and rate limit | T07, T01 | cert-manager, NGINX | 0.5 | `grafana.` route | Valid certificate; 401 without credentials; 429 on burst (R37, R42) |
| T09 | P1 | Logs stack | ECK operator, Elasticsearch, Kibana, Fluent Bit, ILM; Kibana route | T07 | ECK, Fluent Bit | 1.5 | `kibana.` route | Logs from all namespaces visible (R38, R48) |
| T10 | P1 | Traces stack | OTel Collector (traces + span metrics), Jaeger on Elasticsearch; Jaeger route | T09 | OpenTelemetry | 1 | `jaeger.` route | A test span from `telemetrygen` (or curl through agentgateway) appears in Jaeger (R39, R49) |

## Phase P2 — Data services on GKE

| Task ID | Phase | Task | Subtasks | Dependencies | Knowledge Required | Estimated Effort | Deliverable | Acceptance Criteria |
|---|---|---|---|---|---|---|---|---|
| T11 | P2 | MinIO (Silo) | StatefulSet, buckets (`rag-raw`, `feast-offline`, `mlflow`, `llm`, `kfp`), per-service keys | T07 | MinIO | 0.5 | Object store | Buckets listed; ExternalSecret-backed keys work |
| T12 | P2 | PostgreSQL + pgvector | CloudNativePG cluster; DBs `feast`, `airflow`, `mlflow`, `kagent`, `agentregistry`, `warehouse`; `CREATE EXTENSION vector`; load the `ml_history` warehouse export | T07 | PostgreSQL, CNPG | 1 | Database cluster | `\dx` shows `vector`; warehouse row counts match the local export |
| T13 | P2 | Kafka | Strimzi KRaft, 1 broker; topics from EDAI-1 (`clickstream`) | T07 | Kafka | 0.5 | Kafka cluster | Produce/consume round trip works |
| T14 | P2 | Airflow on GKE | Official chart 1.22.0 (Airflow 3.2.2), KubernetesExecutor, connections from Vault; migrate EDAI-1 DAGs from Airflow 2.10.5 to 3 and port tasks to KubernetesPodOperator | T11, T12 | Airflow 2 → 3 migration | 3 | Airflow | `tests_airflow/test_dags.py` passes; one EDAI-1 DAG green on GKE with the `ml_history` profile |
| T15 | P2 | DataHub | Official chart with its prerequisites (sized down); GMS reachable from Airflow tasks | T12, T13 | DataHub | 1.5 | DataHub | EDAI-1 lineage emitted once by `spark_jobs/datahub_emit.py` is visible |

## Phase P3 — Feature store and RAG

| Task ID | Phase | Task | Subtasks | Dependencies | Knowledge Required | Estimated Effort | Deliverable | Acceptance Criteria |
|---|---|---|---|---|---|---|---|---|
| T16 | P3 | RAG corpus generator | `rag-corpus` sub-command; 4 document families; manifest + `_READY.json`; golden Q&A set (for T63) | T02 | Python, existing generator | 1.5 | Corpus on MinIO (local first) | `tests/test_rag_corpus.py`: deterministic, no PII patterns |
| T17 | P3 | Feast repository | Entities, 3 feature views, 2 feature services, stores (pgvector online, S3 offline, SQL registry), `feast apply` Job, `feast serve` | T03, T11, T12 | Feast | 2 | `feature_repo/` | `feast plan` clean; online read of one customer works |
| T18 | P3 | RAG DAG | `pipelines/rag/` tasks + image; DAG `edai_rag_pipeline` | T14, T16, T17 | Airflow, embeddings | 2 | Indexed chunks | `validate` task green; vector search returns relevant chunks (R09) |
| T19 | P3 | Materialize DAG | `edai_feast_materialize` hourly, `materialize-incremental` | T14, T17 | Feast | 0.5 | DAG | Two consecutive runs; the second loads only new rows (R11) |
| T20 | P3 | Stream push job | `spark_jobs/stream_features_push.py` (reuses dp4 helpers), `helm/stream-push/` | T13, T17 | Spark Structured Streaming | 1.5 | Running job | A test event is visible online within 2 min and in the offline Parquet (R12) |
| T21 | P3 | Governance | DataHub lineage, assertions, owners, tags, glossary for RAG + Feast | T15, T18 | DataHub | 1 | Governance metadata | Lineage graph raw → chunks → feature view; assertion results shown (R10) |

## Phase P4 — ML platform

| Task ID | Phase | Task | Subtasks | Dependencies | Knowledge Required | Estimated Effort | Deliverable | Acceptance Criteria |
|---|---|---|---|---|---|---|---|---|
| T22 | P4 | MLflow | Server with PostgreSQL backend and MinIO artifacts | T11, T12 | MLflow | 0.5 | MLflow | UI reachable through port-forward; test run logged |
| T23 | P4 | Kubeflow Pipelines | Standalone install with MinIO | T07, T11 | KFP | 1 | KFP | Hello-world pipeline runs |
| T24 | P4 | Training pipeline | 5 components (load, split, train, evaluate, register); `edai-ml` image; unit tests | T17, T22, T23 | sklearn, KFP SDK | 2.5 | `ml/pipelines/` | Pipeline run green; model + dataset logged (R13) |
| T25 | P4 | Promotion | Gate AUC ≥ max(threshold, production); aliases `latest` / `production`; tags | T24 | MLflow registry | 0.5 | Gate step | A better run is promoted, a worse one is not (R14) |
| T26 | P4 | KServe | Controller (Standard mode); predictor image with the model inside; InferenceService | T25, T07 | KServe | 1.5 | Inference service | `:predict` returns probabilities in [0, 1] (R15) |

## Phase P5 — LLM platform

| Task ID | Phase | Task | Subtasks | Dependencies | Knowledge Required | Estimated Effort | Deliverable | Acceptance Criteria |
|---|---|---|---|---|---|---|---|---|
| T27 | P5 | llm-d spike | GAIE CRDs; standalone router; vLLM overlay with Qwen3-4B-Instruct-2507 on 1 L4 | T03, T04 | llm-d, vLLM | 1.5 | Working router | `/v1/chat/completions` through the router returns 200 (R03) |
| T28 | P5 | Port llm-server settings | Model cache PVC, adapter init container, LoRA flags, probes, PodMonitor into the llm-d overlay; retire `helm/llm-server` | T27 | Kustomize | 1 | llm-d overlay in `infra/k8s/llm/` | Both adapters listed by `/v1/models` |
| T29 | P5 | Gateway → llm-d | Point agentgateway backends (`edai-chat`, `edai-sql-*`) at the router; keys, rate limit, PII guard | T28, T06, T07 | agentgateway | 1 | LLM gateway | 200 with key; 401 without; 429 over limit; 451 on PII (R05) |
| T30 | P5 | LoRA training | Run `llm-train-lora` Job; upload v1/v2 to MinIO | T04, T11 | PEFT | 1 | Adapters | Adapters in `s3://llm/adapters/`; training loss logged (R04) |
| T31 | P5 | Benchmark | `llm-bench` baseline (1 replica) vs optimized (2 replicas, prefix-aware routing, tuned flags) at concurrency 1/4/16/64 | T28 (+ second L4) | vLLM bench | 1.5 | Result table | Throughput and TTFT table with the optimization explained (R06) |
| T32 | P5 | LLM telemetry verify | Compare dashboard queries with live `/metrics`; fix names | T29 | PromQL | 0.5 | Working `edai-llm` dashboard | All R50 panels populated (R50) |
| T33 | P5 | LLM A/B | 50/50 route; `llm-ab-eval` Job; decision | T29, T30, T12 | — | 0.5 | A/B result | Both arms receive traffic; metrics pushed (R53) |
| T34 | P5 | ModelConfig verify | Apply `infra/k8s/llm/kagent-modelconfig.yaml`; one agent answers through the gateway | T29, T44 | kagent | 0.5 | Global ModelConfig | Agent call visible with client label `kagent` (R07) |

## Phase P6 — MCP servers and Web API

| Task ID | Phase | Task | Subtasks | Dependencies | Knowledge Required | Estimated Effort | Deliverable | Acceptance Criteria |
|---|---|---|---|---|---|---|---|---|
| T35 | P6 | Service template | `services/common/edai_service/`: FastAPI app factory, Pydantic settings, async clients, `/healthz` and `/readyz`, metrics, JSON logs, OTel; MCP streamable-HTTP mount | T03 | FastAPI, MCP SDK | 1.5 | Template | Template app passes its tests locally |
| T36 | P6 | feature-mcp | REST + MCP tools `feature_get_user_features`, `feature_get_chunk`; last-known-good cache | T35, T17 | Feast SDK | 2 | Service | Unit tests ≥ 90% coverage; tools listed (R16, R17) |
| T37 | P6 | rag-mcp | Query embedding (`query:` prefix), vector retrieval through Feast, `rag_search_chunks` | T36, T18 | Embeddings | 1.5 | Service | Golden questions retrieve their source chunk in the top 5 |
| T38 | P6 | ml-mcp | Online features → KServe; `ml_predict_purchase`; typed `MODEL_UNAVAILABLE` | T36, T26 | httpx | 1 | Service | Prediction equals a direct KServe call for the same features |
| T39 | P6 | Helm charts | `helm/<svc>/` with RollingUpdate, PDB, probes, ServiceMonitor, NetworkPolicy, ExternalSecret; `--atomic` | T36–T38 | Helm | 1.5 | 3 charts | Broken-tag test rolls back with no client errors (R18) |
| T40 | P6 | Test suites | Fixtures/mocks, EP/BVA, mutmut config, Hypothesis + CrossHair (written with T36–T38) | T36–T38 | pytest, Hypothesis | 2 | Tests | Coverage ≥ 90%, mutation > 80% on changed files, property tests pass (R28–R31) |
| T41 | P6 | Locust | `loadtest/locustfile.py`; SLA thresholds; HTML report | T42 | Locust | 0.5 | HTML report | SLA met or gap explained (R32) |
| T42 | P6 | Web API over HTTPS | `api.` VirtualServer, API-key auth, TLS | T08, T39 | NGINX | 0.5 | Public endpoint | `https://api.edai.<domain>` valid certificate; 401 without key (R43) |
| T43 | P6 | MCP gateway | Federated MCP backend, per-agent identity, CEL tool authorization, NetworkPolicies | T39, T07 | agentgateway | 1.5 | MCP route | Allowed tool works; denied tool returns 403; direct pod access blocked (R23) |

## Phase P7 — Agent platform

| Task ID | Phase | Task | Subtasks | Dependencies | Knowledge Required | Estimated Effort | Deliverable | Acceptance Criteria |
|---|---|---|---|---|---|---|---|---|
| T44 | P7 | kagent 1.x + Substrate | Controller with external PostgreSQL; Substrate; Harness, WorkerPools (gVisor), SandboxTemplate, EgressPolicy; snapshot bucket SA | T03, T04, T12 | kagent, gVisor | 2.5 | Agent runtime | Sample agent runs inside the sandbox; egress outside the allow-list fails (R20) |
| T45 | P7 | Agent 1 (Data/RAG) | Agent CR, RemoteMCPServer `edai-mcp`, Langfuse prompt, golden conversations | T44, T43, T34 | kagent | 1 | Agent 1 | Conversation uses `feature_*` and `rag_search_chunks`; trace visible (R16–R18 deliverables) |
| T46 | P7 | Agent 2 (ML + RAG) | Agent CR, tools `feature_get_user_features`, `ml_predict_purchase`, `rag_search_chunks` | T45, T38 | kagent | 1 | Agent 2 | One conversation uses all three tools (R22) |
| T47 | P7 | Coordinator + A2A gateway | A2A backends and routes; coordinator delegation (native or the `a2a-delegate` fallback); NetworkPolicy blocks direct agent-to-agent traffic | T45, T46 | A2A, agentgateway | 2 | Coordinator | Multi-step question → two A2A hops in the trace (R24, R25) |
| T48 | P7 | KEDA | KEDA install; ScaledObjects on the WorkerPools (scale subresource) | T44 | KEDA | 1 | Autoscaling | Load raises replicas from 2 and they return to 2 afterwards (R19, R25) |
| T49 | P7 | Warm-up and fleet evidence | Cold vs warm start timings; snapshot restore | T44, T45 | Substrate | 0.5 | Timing table | Warm start measurably faster than cold (R27) |
| T50 | P7 | agentregistry | Chart with external PostgreSQL; `arctl apply` for the 3 agents and 3 MCP servers; UI route with basic auth | T12, T08, T45 | arctl | 1 | Catalog | Entries visible in the UI (R08, R21, R26, R41) |
| T51 | P7 | kagent UI route | VirtualServer with basic auth and rate limit | T08, T44 | NGINX | 0.5 | `agents.` route | Chat with an agent through the UI (R40, R42) |

## Phase P8 — CI/CD

| Task ID | Phase | Task | Subtasks | Dependencies | Knowledge Required | Estimated Effort | Deliverable | Acceptance Criteria |
|---|---|---|---|---|---|---|---|---|
| T52 | P8 | Jenkins base | Vault plugin + AppRole; Artifact Registry auth through the VM SA; `gcloud` + kubectl + helm in the agent image; `jenkins/common.groovy` | T05, T06 | Jenkins, JCasC | 1.5 | Jenkins ready | A test job reads a masked Vault value and pushes an image |
| T53 | P8 | RAG pipeline CI/CD | `jenkins/rag-pipeline.Jenkinsfile` | T52, T18 | — | 1 | Pipeline | Green run + DAG smoke (R33) |
| T54 | P8 | MCP + data agent CI/CD | `jenkins/data-agent.Jenkinsfile`; Langfuse prompt render; registry publish | T52, T39, T45 | Langfuse API | 1.5 | Pipeline | Green run; prompt version matches Langfuse (R34) |
| T55 | P8 | Coordinator CI/CD | `jenkins/coordinator.Jenkinsfile` | T54, T47 | — | 0.5 | Pipeline | Green run with the multi-step smoke (R35) |
| T56 | P8 | Stream jobs CI/CD | `jenkins/stream-features.Jenkinsfile` | T52, T20 | — | 0.5 | Pipeline | Green run with the event smoke (R36) |
| T57 | P8 | ML CI/CD (`OPTIONAL`) | `jenkins/ml-model.Jenkinsfile` | T52, T26 | — | 1 | Pipeline | Green run; new InferenceService revision |

## Phase P9 — Observability and A/B

| Task ID | Phase | Task | Subtasks | Dependencies | Knowledge Required | Estimated Effort | Deliverable | Acceptance Criteria |
|---|---|---|---|---|---|---|---|---|
| T58 | P9 | Web API metrics | Instrumentator; `edai-web-api` dashboard | T36, T07 | PromQL | 0.5 | Dashboard | Populated during the Locust run (R46) |
| T59 | P9 | Compute dashboards | Bundled + `edai-compute`; GPU row optional | T07 | Grafana | 0.5 | Dashboard | CPU/RAM/disk/network per namespace (R47) |
| T60 | P9 | Trace and log correlation | JSON logs with `trace_id`; OTel in services; Kibana saved searches | T09, T10, T36 | OTel | 1 | Correlated signals | A trace ID finds its logs across services (R48, R49) |
| T61 | P9 | Agent telemetry | Tool counters, span metrics, `edai-agents` dashboard | T43, T47, T10 | PromQL | 1 | Dashboard | Calls per agent, calls and failures per tool populated (R51) |
| T62 | P9 | Agent A/B | ModelConfig `edai-variant-b`; arms a/b; weighted A2A; `agent-ab-eval` Job | T47, T61 | — | 1.5 | A/B result | Both arms receive traffic; comparison dashboard (R52) |

## Phase P10 — Novel ideas, docs, evidence

| Task ID | Phase | Task | Subtasks | Dependencies | Knowledge Required | Estimated Effort | Deliverable | Acceptance Criteria |
|---|---|---|---|---|---|---|---|---|
| T63 | P10 | Ragas gate | `pipelines/rag/eval/`; baseline; Jenkins stage | T37, T53, T29 | Ragas | 1.5 | Gate | Bad chunking config blocked, good one passes (R56) |
| T64 | P10 | Chaos Mesh | Install (scoped); experiments E1–E4 with and without protection | T39, T41 | Chaos Mesh | 1.5 | Results table | All "with protection" runs meet their hypothesis (R57) |
| T65 | P10 | README and `docs/edai2/` | Deployable-unit diagram, results tables, one doc per area | All delivery tasks | Technical writing | 2 | Docs | R02 rules met; every link resolves (R55) |
| T66 | P10 | Evidence and final RTM | Screenshots, logs, HTML reports; update 16 statuses with evidence links | All | — | 1 | Final RTM | Every row `Done (evidence)` or explicitly explained |

**Total effort:** 76.5 person-days (`estimate`), the sum of the table.
Waiting time comes on top: quota approval, image pulls and first-time chart debugging.

## Critical path

```mermaid
flowchart LR
    T01 --> T04 --> T07 --> T12 --> T17 --> T36 --> T39 --> T43 --> T45 --> T47 --> T55 --> T66
    T03 --> T44 --> T45
    T04 --> T27 --> T28 --> T29 --> T34 --> T45
```

The longest chain runs through:
- the Feast online store (T17);
- the first MCP server (T36);
- the MCP gateway (T43);
- the agents (T45, T47).

The LLM lane (T27–T29) and the kagent install (T44) must both finish before T45. They are the two highest-risk joins.

## Parallel lanes

| Lane | Tasks | Can start | Notes |
|---|---|---|---|
| A. Platform | T04 → T05 → T06 → T07 → T08 → T09 → T10 | After T01, T03 | Cloud spend starts here |
| B. Local-first code | T16, T35, T36 and T40 (against local Feast/Postgres from Compose), `ml/` components and their unit tests, agent manifests | Immediately after T02 | No GCP needed; uses the waiting time for quota |
| C. GPU / LLM | T27 → T28 → T29 → T32; T30, T31, T33 | After T04 (GPU node) | Second L4 only for T31 |
| D. Data and ML | T11–T15 → T17–T21 → T22–T26 | After T07 | — |
| E. Agents | T44 (early, as a spike) → T45–T51 | T44 after T03/T04; the rest after T43 + T29 | — |
| F. CI/CD | T52 early; T53–T57 as each component lands | After T05/T06 | — |
| G. Observability | T58–T62 | As their sources exist | — |

## Blockers

| Blocker | Blocks | Mitigation |
|---|---|---|
| L4 quota not approved (T01) | P5, T31 (second L4) | Request on day 1. Fallback: llm-d CPU variant for R03 functional evidence, with the GPU benchmark later |
| GKE does not offer K8s ≥ 1.37 (T03) | T44 and all of P7 | RAPID channel; else kagent 0.10.x, which also makes agentregistry fully compatible (see 15, K-01) |
| Domain not chosen (T01) | T08, T42, T50, T51 | Use `<ip>.sslip.io` hostnames with Let's Encrypt staging during development; the final R43 evidence needs the real domain |
| Feast vector / S3 offline unsupported in the pinned version (T03) | T17, T18, T24 | K-04 fallback in 15 |

## High-risk tasks

T27/T28 (llm-d on a single L4 with a 4B model), T44 (kagent 1.x maturity), T47 (no native A2A tool type), T48 (KEDA on WorkerPool, K-07), T17 (Feast capabilities), T15 (DataHub resource load).
Each is scheduled as an early spike so that a fallback can be chosen before downstream work depends on it.

## Milestones

Rubric points (out of 100) unlocked when the milestone has evidence:

| Milestone | Tasks | Rubric rows | Points |
|---|---|---|---|
| M0 Ready | T01–T03 | — | 0 |
| M1 Platform | T04–T10 | R37, R38, R39, R42, R44, R45, R47, R48, R49, R54 | 14 |
| M2 Data and features | T11–T21 | R09–R12 | 8 |
| M3 ML | T22–T26 | R13–R15 | 6 |
| M4 LLM | T27–T34 | R03–R07, R50, R53 | 12 |
| M5 Tools and Web API | T35–T43 | R16, R17, R18, R23, R28–R32, R43, R46 | 17 |
| M6 Agents | T44–T51 | R08, R19, R20, R21, R22, R24, R25, R26, R27, R40, R41 | 26 |
| M7 CI/CD | T52–T57 | R33–R36 | 8 |
| M8 Telemetry and A/B | T58–T62 | R51, R52 | 3 |
| M9 Finish | T63–T66 | R55–R57 | 6 |
| **Total** | | | **100** |

Some rows need evidence from more than one milestone. For example, R48/R49 are counted at M1 but fully shown in T60, and R16–R18 are delivered at M5 but packaged with Agent 1 at M6.
The milestone column records where the row first becomes demonstrable.

## Recommended order

1. **Day 1:** T01 (it has a lead time), T02, then T03.
2. **While the quota is pending:** lane B: T16, T35, T36 with tests (T40), against the local Compose stack.
3. **Foundation:** T04 → T07, then T08 (cheap points R37, R42), then T09/T10.
4. **Two spikes as soon as the cluster exists:** T27 (llm-d) and T44 (kagent 1.x). Their results decide the fallbacks early.
5. **Data → features → tools:** T11–T13, T17, T18, T37, T38 (after T22–T26), T39, T43.
6. **Agents:** T45 → T46 → T47, then T48–T51.
7. **CI/CD:** T52 early, the Jenkinsfiles as each component stabilises.
8. **Telemetry and A/B:** T58–T62.
9. **Novel ideas and docs last:** T63–T66.

**First 10 tasks:** T01, T02, T03, T16, T35, T04, T05, T06, T07, T27.
