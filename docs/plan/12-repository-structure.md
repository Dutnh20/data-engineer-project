# 12 — Target Repository Structure

## Principles

`ARCHITECTURE DECISION`:

1. **One deployable unit per folder.**
   - A folder with a `Dockerfile` has exactly one Helm chart (in `helm/`) or one manifest set (in `infra/k8s/`).
   - It is built by exactly one Jenkins pipeline.
2. **Extend, do not move.**
   - EDAI-1 folders keep their paths. The README, evidence and Compose files link to them, and EDAI-1 is graded on them.
   - New code goes into new folders, or into an existing package when it reuses that package's helpers. Example: the RAG corpus generator becomes a sub-command of `edai_generator`.
3. **No decorative folders.** Each new folder below is created only by the task that first puts working code in it.
4. **Tests sit next to their service** (`services/<svc>/tests/`) so each Jenkins pipeline can run and gate only its own suite.
   Shared and repo-level code keeps using `tests/`.
5. **Docs follow the README rule (R02/R55):**
   - the README holds the deployable-unit diagram and links;
   - each area has one doc in `docs/edai2/`;
   - each doc starts with a summary of results and evidence.

## Target tree

`(new)` = planned folder. `(exists)` = already in the repo. `(rework)` = exists but changes. `(retire)` = removed when its replacement is verified.

```text
edai-synthetic-generator/
├── README.md                     (exists)  EDAI-1 + EDAI-2 overview, deployable-unit diagram, results tables
├── edai_generator/               (exists)  + `rag-corpus` sub-command and golden Q&A set (T16, T63)
├── pipelines/                    (exists)  dp1_source_to_bronze.py
│   └── rag/                      (new)     RAG task code: load_clean, chunk, embed, write, validate, emit_datahub; Dockerfile
│       └── eval/                 (new)     Ragas quality gate (N1)
├── spark_jobs/                   (exists)  + stream_features_push.py (T20); reuses dp4 helpers
├── airflow/dags/                 (exists)  + edai_rag_pipeline.py, edai_feast_materialize.py
├── feature_repo/                 (new)     Feast: feature_store.yaml (templated), entities, feature views, feature services; Dockerfile (feast serve + apply)
├── ml/                           (new)     Purchase-propensity ML
│   ├── pipelines/                (new)     KFP pipeline + components (load, split, train, evaluate, register)
│   ├── predictor/                (new)     KServe custom predictor + Dockerfile (model-inside-image)
│   ├── tests/                    (new)     labels, split, predictor idempotency, promotion gate
│   └── Dockerfile                (new)     `edai-ml` component image
├── services/                     (new)     In-house MCP servers (FastAPI + Pydantic + async)
│   ├── common/edai_service/      (new)     Shared: tool-call metrics, JSON logs, OTel set-up, Feast client
│   ├── feature-mcp/              (new)     Web API (REST) + MCP: user features, chunk by id
│   │   ├── app/  tests/  Dockerfile  pyproject.toml
│   ├── rag-mcp/                  (new)     MCP: query embedding + vector search
│   │   ├── app/  tests/  Dockerfile  pyproject.toml
│   └── ml-mcp/                   (new)     MCP: online features → KServe prediction
│       ├── app/  tests/  Dockerfile  pyproject.toml
├── agents/                       (new)     kagent 1.x manifests (no prompts; prompts live in Langfuse)
│   ├── harness.yaml              (new)     Harness + WorkerPools + SandboxTemplate + EgressPolicy
│   ├── data-agent/               (new)     agent.yaml (arms a/b for R52), registry.yaml
│   ├── ml-rag-agent/             (new)     agent.yaml, registry.yaml
│   ├── coordinator/              (new)     agent.yaml, registry.yaml
│   └── keda/                     (new)     ScaledObjects for the WorkerPools
├── helm/                         (exists)
│   ├── llm-server/               (retire)  replaced by the llm-d overlay (T28); kept until T28 is verified
│   ├── feature-mcp/  rag-mcp/  ml-mcp/   (new) Deployment, Service, HPA/PDB, probes, ServiceMonitor, NetworkPolicy, ExternalSecret
│   └── stream-push/              (new)     Spark streaming Deployment for the Feast push job
├── llm/                          (exists)  LoRA training, SQL dataset, A/B eval, bench summary (reused)
├── infra/
│   ├── terraform/                (exists)  9 modules; gpu pool max 1 → 2 (T04)
│   ├── ansible/                  (exists)  common, docker, vault, jenkins, langfuse
│   ├── helm/                     (exists)  install.sh + values/ (extended per phase)
│   └── k8s/                      (exists)  base/, ingress/, llm/
│       ├── llm/                  (rework)  + llm-d overlay (router values, model-server kustomization), InferencePool route
│       ├── data/                 (new)     MinIO, CloudNativePG cluster, Strimzi Kafka CRs
│       ├── ml/                   (new)     MLflow, KServe InferenceService
│       ├── gateways/             (new)     agentgateway MCP + A2A backends, policies, routes
│       ├── observability/        (new)     ECK, Fluent Bit, OTel Collector, Jaeger values; dashboards/*.json
│       └── network-policies/     (new)     default-deny + allow rules per namespace
├── jenkins/                      (new)     rag-pipeline, data-agent, coordinator, stream-features, ml-model Jenkinsfiles + common.groovy
├── loadtest/                     (new)     locustfile.py, SLA thresholds
├── chaos/                        (new)     Chaos Mesh experiment CRs (N2)
├── tests/                        (exists)  repo-level unit tests (+ test_rag_corpus.py, test_rag_chunk.py)
├── tests_airflow/ tests_spark/   (exists)  + DAG import tests for the new DAGs
├── docs/
│   ├── plan/                     (new)     this planning set
│   └── edai2/                    (new)     one doc per area + evidence/
└── evidence/                     (exists)  EDAI-1 evidence (EDAI-2 evidence goes to docs/edai2/evidence/)
```

## Per-directory responsibilities

| Directory | Purpose | Dockerfile | Helm / manifests | Tests | CI pipeline | Rubric |
|---|---|---|---|---|---|---|
| `edai_generator/` (`rag-corpus`) | Synthetic Vietnamese RAG corpus + golden set | Existing root `Dockerfile` | Airflow task / Job | `tests/test_rag_corpus.py` | R33 RAG | R09 |
| `pipelines/rag/` | Chunk, embed, write to Feast, validate, DataHub lineage | Yes (`edai-rag-tasks`) | KubernetesPodOperator in the DAG | `tests/test_rag_chunk.py` | R33 RAG | R09, R10 |
| `pipelines/rag/eval/` | Ragas gate | Same image | Job | Gate-logic unit test | R33 RAG (stage) | R56 |
| `airflow/dags/` | RAG DAG, materialize DAG | Airflow image (existing pattern) | Airflow chart | `tests_airflow/test_dags.py` | R33 RAG | R09, R11 |
| `feature_repo/` | Feast definitions, `feast apply`, feature server | Yes (`edai-feature-repo`) | Feast server Deployment + apply Job | `feast plan` in CI; definition unit test | R33 RAG and R36 stream | R11, R12 |
| `spark_jobs/stream_features_push.py` | Kafka → Feast push (online + offline) | Existing Spark image | `helm/stream-push/` | `tests_spark/` (parse + batch-to-push mapping) | R36 | R12 |
| `ml/` | KFP pipeline and components | Yes (`edai-ml`) | KFP upload | `ml/tests/` | OPTIONAL ML | R13, R14 |
| `ml/predictor/` | KServe predictor with the model inside | Yes (`edai-purchase-model:<ver>`) | `infra/k8s/ml/` InferenceService | `ml/tests/test_predictor.py` | OPTIONAL ML | R15 |
| `services/feature-mcp/` | Web API + MCP tools on the online store | Yes | `helm/feature-mcp/` | `services/feature-mcp/tests/` | R34 | R16–R18, R28–R32, R43 |
| `services/rag-mcp/` | RAG search tool | Yes | `helm/rag-mcp/` | `services/rag-mcp/tests/` | R34 | R16–R18, R22 |
| `services/ml-mcp/` | Prediction tool | Yes | `helm/ml-mcp/` | `services/ml-mcp/tests/` | R34 | R22, R31 |
| `agents/` | Agent, Harness, WorkerPool, KEDA, registry manifests | No (declarative; image only for the `a2a-delegate` fallback) | Applied by Jenkins | Scripted conversations (integration) | R34 (data agent, Agent 2), R35 (coordinator) | R16–R27, R52 |
| `llm/` + `infra/k8s/llm/` | LLM training, eval, bench; llm-d overlay; gateway | Uses upstream vLLM image | Kustomize + manifests | `tests/test_llm.py` | Manual Jobs (`NOT A RUBRIC ITEM` for CI) | R03–R07, R50, R53 |
| `infra/terraform/`, `infra/ansible/` | Cloud + VM | — | — | `terraform validate`, `ansible-lint` | Manual (`OPTIONAL`: Jenkins plan-only job) | R44, R45 |
| `infra/k8s/*`, `infra/helm/` | Platform manifests and install order | — | Yes | Server-side dry-run | Manual install script | R37–R43, R46–R49, R54 |
| `jenkins/` | Pipelines as code | — | — | Jenkins replay / lint (`TO VERIFY` tool) | — | R33–R36 |
| `loadtest/` | Locust SLA test | — | — | — | Manual run (local), as the rubric asks | R32 |
| `chaos/` | Chaos experiments | — | Chaos Mesh CRs | Recorded runs | Manual | R57 |
| `docs/edai2/` | Final docs and evidence | — | — | Link check | — | R55 |

## Python packaging for new services

- Each service has its own `pyproject.toml` with pinned runtime dependencies plus `[project.optional-dependencies] test`.
  The services do not share the root `requirements.txt`, so the images stay small.
- **Shared code** (tool-call metrics wrapper, JSON log formatter, OTel set-up, Feast client factory) is small: one module, `services/common/edai_service/` (planned).
  It is created by T35 (service template) and installed into each image at build time, so the three services do not copy it.
- Formatting and linting: `ruff`, configured once in the root `pyproject.toml` (planned).

## Documentation layout for the final submission (R55)

| Doc (planned) | Covers |
|---|---|
| `README.md` (updated) | Deployable-unit diagram with numbered flows, the results table per rubric area, links |
| `docs/edai2/infrastructure.md` | Terraform, Ansible, cluster, Vault (R44, R45, R54) |
| `docs/edai2/llm-platform.md` | llm-d, LoRA, benchmark, ModelConfig (R03–R07); supersedes `docs/edai2_llm_platform.md` |
| `docs/edai2/data-platform.md` | RAG pipeline, governance, Feast (R09–R12) |
| `docs/edai2/ml-platform.md` | KFP, MLflow, KServe (R13–R15) |
| `docs/edai2/agent-platform.md` | MCP servers, agents, registry, Substrate, KEDA (R16–R27) |
| `docs/edai2/gateway-security.md` | NGINX, agentgateway, HTTPS, Vault (R05, R23, R24, R37–R43, R54) |
| `docs/edai2/cicd-testing.md` | Jenkins, tests, Locust (R28–R36) |
| `docs/edai2/observability.md` | R46–R51 |
| `docs/edai2/ab-testing.md` | R52, R53 |
| `docs/edai2/novel-ideas.md` | R56, R57 |
| `docs/edai2/evidence/` | Screenshots, logs, HTML reports |

## Hygiene items from the audit (02)

| Item | Action | Task |
|---|---|---|
| `BAT_DAU_O_DAY.md` is deleted, but the README and 3 docs still link to it | Restore it, or remove the links | T02 |
| `Plan_project.md` is untracked | Commit it, or move it into `docs/` | T02 |
| `docs/rubric_raw.txt` lost the hyperlinks | 01 has the link table; regenerate the raw file if needed | T02 |
| `infra/helm/install.sh` needs the executable bit | `git add --chmod=+x` when committing | T02 |
