# 02 — Current State Audit

Audit date: 2026-12-11, branch `claude/fervent-carson-gfr1g3`, last commit `57a1717`.
A component is marked complete only when its execution is proven: an evidence file, a screenshot, or a recorded run.
A folder that merely exists does not count.

## Status legend

| Status | Meaning |
|---|---|
| `Done (evidence)` | Executed; output or screenshots committed |
| `Drafted, unverified` | Code exists and passed static checks only (lint, validate, dry-run, unit tests); never deployed |
| `Needs rework` | Code exists but conflicts with a rubric requirement or with a decision in this plan |
| `Interrupted` | Execution started and did not finish |
| `Not started` | No code or configuration exists |

## EDAI-1 assets (local Docker Compose platform, reused by EDAI-2)

| Component | Existing Status | Evidence | Missing Work | Next Action |
|---|---|---|---|---|
| Synthetic data generator (`edai_generator/`) | Done (evidence) | `evidence/smoke_validation.json`, `evidence/ml_history_validation.json`, README "Tóm tắt kết quả" | Nothing for EDAI-2 beyond the RAG text generator (new) | Extend for the RAG corpus (T16) |
| 100 GB dataset (`output/full`) | Interrupted | Generation finished. Validation run 5 (`--chunks 16`) stopped at 02:21 on 2026-12-11 when the session ended; no `validation.json` | Complete the validation and upload | Re-run `python -m edai_generator validate --out output/full --memory-limit 4GB --threads 4 --chunks 16` (T02) |
| MinIO / Silo (`compose.yaml`) | Done (evidence) | `docs/images/minio/*.png` | GKE deployment | T11 |
| Kafka (`compose.yaml`) | Done (evidence) | `evidence/stream_plan_report.json`, `docs/pipeline_07_flink.md` | GKE deployment (Strimzi) | T13 |
| Airflow DAGs DP1–DP4 (`airflow/dags/`, `compose.airflow.yaml`) | Done (evidence) | `docs/images/airflow/*.png`, `docs/pipeline_04_airflow.md` | Runs on Docker Desktop with `DockerOperator`; GKE needs `KubernetesPodOperator` | T14 |
| Spark batch jobs DP2/DP3 (`spark_jobs/`) | Done (evidence) | `evidence/dp2_validation.json`, `evidence/bench_results_ml_gold_v1.jsonl` | Image push to Artifact Registry | T14 |
| Offline feature table `feat_customer_orders_90d` (`spark_jobs/feat_customer_orders.py`) | Done (evidence) | `docs/pipeline_06_features.md`, `docs/images/minio/06_feat.png`, `docs/images/datahub/06_feat_schema.png` | Feast registration as a batch source | T17 |
| Streaming DP4 (`spark_jobs/dp4_stream_to_silver.py`) | Done (evidence) | `docs/pipeline_05_stream.md` | Windowed feature aggregation and Feast push to online and offline | T20 |
| Flink jobs (`flink_jobs/`) | Done (evidence) | `docs/images/flink/*.png` | Not needed for EDAI-2 | — |
| PostgreSQL warehouse + dbt (`compose.warehouse.yaml`, `dbt/`) | Done (evidence) | `evidence/dbt_build.txt`, `docs/images/schema/*.png` | Warehouse on GKE; read-only role for `llm/ab_eval.py` | T12 |
| DataHub (`compose.datahub.yaml`, `spark_jobs/datahub_emit.py`) | Done (evidence) | `docs/images/datahub/*.png`, `docs/data_governance.md` | GKE deployment; RAG and Feast lineage | T15, T21 |
| Iceberg + dbt (EDAI-1 novel ideas) | Done (evidence) | `docs/novel_ideas.md`, `docs/images/novel/*.png` | Already used as EDAI-1 novel ideas; not reused for R56/R57 | — |
| Unit tests (`tests/`, `tests_spark/`, `tests_airflow/`) | Done (evidence) | `evidence/unit_tests.txt`. In this session, 30 tests in `tests.test_generator` and `tests.test_llm` pass | The edai-2 testing rubric (coverage, mutation, property-based) applies to the new Web API/MCP code | T40 |

## EDAI-2 work drafted in this branch (uncommitted)

| Component | Existing Status | Evidence | Missing Work | Next Action |
|---|---|---|---|---|
| Terraform, 9 root modules (`infra/terraform/`: bootstrap, network, registry, iam, storage, budget, gke, vm, dns) | Drafted, unverified | `terraform validate` and `terraform fmt -check` pass; provider google 7.46.2; lock files generated | GPU pool `max` is 1 and must be 2 (user decision); never applied; no screenshots (R44) | T04 |
| Ansible roles common, docker, vault, jenkins, langfuse (`infra/ansible/`) | Drafted, unverified | `ansible-playbook --syntax-check` and `ansible-lint --offline` pass | Never run against a VM; no screenshots (R45) | T05 |
| Cluster base manifests (`infra/k8s/base/`: namespaces, StorageClass, ClusterIssuers, Vault ClusterSecretStore) | Drafted, unverified | Server-side dry-run on k3s v1.34 with all CRDs passed | Apply on GKE | T06, T07 |
| NGINX VirtualServers and Policies (`infra/k8s/ingress/`: Grafana, `llm.`, basic auth, rate limit) | Drafted, unverified | Same dry-run | Routes for Kibana, Jaeger, kagent UI, registry UI, `api.` | T08–T10, T42, T50, T51 |
| Install script and Helm values (`infra/helm/install.sh`, `infra/helm/values/`) | Drafted, unverified | All pinned chart versions confirmed to exist in their registries | Never run; steps for llm-d, kagent 1.x and the data platform not included | T07 |
| LLM model server (`helm/llm-server/`, standalone vLLM v0.35.0) | **Needs rework** | `helm lint` and `helm template` pass | R03 requires the **llm-d** quickstart. The vLLM settings (LoRA, PVC cache, probes, NetworkPolicy, PodMonitor) must move into an llm-d model-server overlay | T27, T28 |
| agentgateway LLM gateway (`infra/k8s/llm/agentgateway.yaml`) | Drafted, unverified | Dry-run passed against agentgateway v1.8.1 CRDs | `baseURL` must point to the llm-d router Service; MCP and A2A roles not written | T29, T43, T47 |
| Global ModelConfig (`infra/k8s/llm/kagent-modelconfig.yaml`) | Drafted, unverified | Dry-run passed against kagent-crds 1.0.1 (`api.kagent.dev/v1alpha3`) | Needs a running kagent 1.x and a real agent call | T34 |
| Custom LLM: LoRA training, A/B eval, benchmark (`llm/`, `infra/k8s/llm/jobs/`) | Drafted, unverified | `tests/test_llm.py` (9 tests) passes; all 165 gold SQL statements run on the local warehouse; Job bash scripts pass `bash -n` | Never run on a GPU; benchmark must target the llm-d router | T30, T31, T33 |
| LLM telemetry dashboard (`infra/k8s/llm/llm-telemetry-dashboard.json`) | Drafted, unverified | JSON test passes | agentgateway histogram names and llm-d metric names not yet observed live | T32 |
| Design docs (`docs/edai2_infrastructure_design.md`, `docs/edai2_llm_platform.md`) | Drafted | — | Contain the deltas listed below | Update after approval |

## Not started

The following have no code or configuration in the repository:

- **Data and ML platform:**
  - Feast feature repository and stores (R09, R11, R12).
  - RAG corpus and RAG pipeline (R09, R10).
  - MLflow, Kubeflow Pipelines, KServe (R13–R15).
- **Services and agents:**
  - FastAPI MCP servers and Web API (R16–R18, R22).
  - kagent controller and Agent Substrate (R19, R20, R25, R27).
  - The three agents (R19, R22, R25).
  - KEDA scaling of agents (R19, R25).
  - agentregistry (R08, R21, R26, R41).
- **Gateways:** agentgateway as MCP and A2A gateway (R23, R24).
- **Testing:** pytest coverage gate, EP/BVA, mutmut, Hypothesis/CrossHair, Locust (R28–R32).
- **CI/CD:** Jenkinsfiles (R33–R36). Jenkins itself is provisioned only through the Ansible role. Langfuse prompts (R34, R35).
- **Observability:**
  - Logging stack: Elasticsearch, Kibana, Fluent Bit (R38, R48).
  - Tracing stack: OpenTelemetry Collector, Jaeger (R39, R49).
  - Web API metrics (R46) and agent telemetry (R51).
- **A/B testing** between agent model configs (R52).
- **EDAI-2 novel ideas** (R56, R57) and the EDAI-2 README section (R55).

## Repository hygiene findings

| Finding | Impact | Next Action |
|---|---|---|
| All EDAI-2 work is uncommitted, including `infra/terraform`, `infra/ansible`, `infra/k8s`, `infra/helm`, `helm/`, `llm/`, `tests/test_llm.py`, docs, and the `edai_generator` `--chunks` change | Work could be lost; nothing is reviewable | Commit on the branch (T02); `install.sh` needs `git add --chmod=+x` |
| `BAT_DAU_O_DAY.md` is deleted in the working tree. `Plan_project.md` (untracked) appears to replace it | `README.md:7` and three docs link to the deleted file (R55 risk) | Decide whether to rename back or update the links (T65); left untouched in this planning step |
| `docs/rubric_raw.txt` lost the hyperlinks | Tutorials were not visible to earlier design work | Use `01-requirement-analysis.md` as the link reference |

## Deltas from the earlier EDAI-2 design documents

This plan supersedes the following points. The earlier files are not edited during planning.

| Earlier design (`docs/edai2_infrastructure_design.md`, `docs/edai2_llm_platform.md`) | This plan | Reason |
|---|---|---|
| Standalone vLLM chart | llm-d router (standalone mode) + vLLM model server | R03 tutorial link |
| GPU pool 0–1 × L4 | GPU pool 0–2 × L4; second node only during benchmarks | User decision; llm-d routing needs at least 2 replicas to show benefit |
| Istio + Knative + KServe (serverless) | KServe in RawDeployment/Standard mode, no Istio/Knative | No rubric row needs serverless or a mesh; lower resource use and fewer moving parts |
| Feast online store on Redis | Feast online store on PostgreSQL + pgvector (one store for features and chunk vectors) | R09 stores embeddings in Feast; Feast's vector retrieval needs a vector-capable online store (`TO VERIFY` T03) |
| kagent-sigs Agent Sandbox + Agent Substrate side by side | kagent 1.x with Agent Substrate only (sandbox class gVisor) | User decision; the agent-sandbox tutorial link is dead |
| Agent registry in namespace `agents` | agentregistry in its own namespace `agentregistry`, catalog only | Chart default; kagent 1.x is incompatible with registry-driven deploy |
