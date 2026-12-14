# 09 — CI/CD and Testing Plan

## Objective

`RUBRIC REQUIREMENT`:

| Rows | Requirement |
|---|---|
| R33–R36 | Jenkins CI/CD (test + build + auto-deploy) for the RAG data pipeline, MCP servers with the data agent, the coordinator agent, and the stream feature jobs. Agents take their system prompt from Langfuse. Secrets live in Jenkins/Vault, never in code |
| R28–R32 | PR testing (coverage > 90% with fixtures and mocks, EP/BVA, mutmut > 80% on changed code, Hypothesis idempotency with CrossHair) and a local Locust load test with an HTML SLA report |

`OPTIONAL IMPROVEMENT` (`NOT A RUBRIC ITEM`): a pipeline for ML model build and deploy, and a pipeline for Agent 2.
Agent 2 reuses the agent pipeline with a parameter.

## Architecture

The CI/CD diagram is in 03 §7.

- **Jenkins:** runs on the VM (`infra/ansible/roles/jenkins`: custom image, plugins, JCasC, Docker socket).
- **Triggers:** the VM has no public IP, so **SCM polling** (every 2 minutes) is the default trigger (`ARCHITECTURE DECISION`).
  `OPTIONAL`: expose only `/github-webhook/` through NGINX to the VM's internal IP.
- **One Jenkinsfile per rubric pipeline**, plus a small shared Groovy file:

| Jenkinsfile (planned) | Rubric | Watches paths |
|---|---|---|
| `jenkins/rag-pipeline.Jenkinsfile` | R33 | `edai_generator/` (RAG corpus), `pipelines/rag/`, `airflow/dags/edai_rag_pipeline.py`, `feature_repo/` |
| `jenkins/data-agent.Jenkinsfile` | R34 | `services/feature-mcp/`, `services/rag-mcp/`, `services/ml-mcp/`, `helm/*-mcp/`, `agents/data-agent/` (Agent 2 runs with `AGENT=ml-rag-agent`) |
| `jenkins/coordinator.Jenkinsfile` | R35 | `agents/coordinator/`, A2A gateway policies |
| `jenkins/stream-features.Jenkinsfile` | R36 | `spark_jobs/stream_features_push.py`, `spark_jobs/dp4_stream_to_silver.py`, `helm/stream-push/`, `feature_repo/` |
| `jenkins/ml-model.Jenkinsfile` | OPTIONAL | `ml/` |
| `jenkins/common.groovy` | — | Shared steps: Vault credentials, build/push, `helm --atomic`, smoke checks |

## Components: stages common to every pipeline

| # | Stage | What it does | Gate / failure behaviour |
|---|---|---|---|
| 1 | Checkout | Git SHA becomes the image tag | — |
| 2 | Unit tests | `pytest` (with `pytest-cov`, `pytest-asyncio`, Hypothesis) for the changed component; JUnit + coverage XML published | Coverage `--cov-fail-under=90` for service code (R28) |
| 3 | Code quality | `ruff check` + `ruff format --check`; `helm lint`; `feast plan` (data pipelines); kubeconform or server-side dry-run of manifests | Any error fails |
| 4 | Mutation test (PR builds only) | `mutmut run` limited to Python files changed against the target branch (`git diff --name-only origin/main...HEAD`) | Score > 80% (R30) |
| 5 | Build | `docker build` (multi-stage, same style as EDAI-1 `Dockerfile`) | — |
| 6 | Push | Artifact Registry `asia-southeast1-docker.pkg.dev/<project>/edai/<image>:<sha>`, authenticated with the VM service account | — |
| 7 | Deploy | `helm upgrade --install --atomic --timeout 5m --set image.tag=<sha>`; for Airflow, the DAG image tag; for agents, the Langfuse prompt render plus Agent CR apply | `--atomic` rolls back automatically on failure |
| 8 | Health / smoke check | Pipeline-specific (table below) | Failure → `helm rollback` to the previous revision (or Agent CR restore) and the build is marked failed |
| 9 | Publish (agents, MCP servers) | `arctl apply` to agentregistry (catalog) | — |

**Secrets:**
- The Jenkins Vault plugin reads `edai/jenkins/*`, `edai/langfuse` and `edai/api-clients` into masked environment variables.
- Nothing secret lives in Jenkinsfiles, job configuration or images (R33, R54).

## Pipeline-specific details

| Pipeline | Build artefacts | Deploy target | Smoke check |
|---|---|---|---|
| R33 RAG data pipeline | Images `edai-rag-tasks`, `edai-feature-repo` | Airflow DAG image tag update; `feast apply` (Job) | Trigger `edai_rag_pipeline` on a small `corpus_version` through the Airflow REST API and wait for success; `rag-mcp` returns at least 1 chunk for a known question |
| R34 MCP servers + data agent | Images `feature-mcp`, `rag-mcp`, `ml-mcp` | 3 Helm releases in `mcp`, then the `data-agent` Agent CR with the prompt from Langfuse | `tools/list` and a sample `tools/call` through the MCP gateway; a scripted question to the agent through A2A returns 200 and uses the expected tool |
| R35 Coordinator | No image (declarative agent; image only if the `a2a-delegate` fallback is used) | Coordinator Agent CR + prompt | A scripted multi-step question that needs both specialists; the trace shows two A2A hops |
| R36 Stream feature jobs | Spark image with `stream_features_push.py` | Helm release `stream-push` in `feature-store` | Pod Ready; produce 1 synthetic event; the online value is visible through `feature-mcp` within 2 minutes |
| OPTIONAL ML model | `edai-ml` (KFP components), `edai-purchase-model:<mlflow_version>` | KFP pipeline upload; KServe InferenceService | `:predict` returns a value in [0, 1] |

**Langfuse prompt step (R34, R35):**
1. Fetch prompt `edai-<agent>` with label `production`.
2. Render ConfigMap `agent-prompts` with the annotation `langfuse/version`.
3. Apply it with the Agent CR.
4. The smoke check asserts that the annotation equals the fetched version.

## Testing plan (R28–R32)

`ARCHITECTURE DECISION`: new service code uses **pytest**, because coverage, Hypothesis, mutmut and async test plugins are pytest-based.
Existing `unittest` suites keep working, since pytest runs them unchanged.

| Rubric | Technique | Scope | Location (planned) | Tooling |
|---|---|---|---|---|
| R28 | Unit tests, coverage > 90%, **fixtures** and **mocks**, Web API tested | `services/feature-mcp/app`, `services/rag-mcp/app`, `services/ml-mcp/app` | `services/<svc>/tests/test_api.py`, `conftest.py` | `pytest`, `pytest-cov`, `pytest-asyncio`, FastAPI `TestClient` / `httpx.AsyncClient`, `unittest.mock` for the Feast store, `respx` for KServe HTTP |
| R29 | Equivalence partitioning + boundary value analysis, parametrized | Input validation and limits (table below) | `services/feature-mcp/tests/test_validation.py` | `pytest.mark.parametrize` with case IDs `ep-*` / `bva-*` |
| R30 | Mutation testing on changed code, score > 80% | Files changed in the PR | `pyproject.toml` `[tool.mutmut]`; CI stage 4 | `mutmut` (version `TO VERIFY`) |
| R31 | Idempotency with property-based testing, CrossHair backend | Prediction consistency (`ml-mcp` vector builder + predictor), chunking and `chunk_id` determinism, feature response for repeated calls | `services/ml-mcp/tests/test_idempotency.py`, `tests/test_rag_chunk.py` | `hypothesis` + `hypothesis-crosshair` (`@settings(backend="crosshair")`); versions `TO VERIFY` |
| R32 | Load test, HTML SLA | REST endpoints of the Web API (`/v1/users/{id}/features`, `/v1/chunks/{id}`) | `loadtest/locustfile.py` → `docs/edai2/evidence/locust_sla.html` | Locust headless `--html` |

### EP / BVA design (R29)

| Input | Equivalence classes | Boundary values |
|---|---|---|
| `customer_id` (int64 > 0) | Valid existing; valid but unknown; zero/negative; non-numeric; above int64 | 0, 1, max known, max known + 1, 2^63 − 1, 2^63 |
| `chunk_id` (16 hex characters) | Valid; wrong length; non-hex | 15, 16, 17 characters |
| `top_k` for RAG search (1–20) | In range; below; above | 0, 1, 20, 21 |
| `query` length (1–1000 characters) | Empty; normal; too long | 0, 1, 1000, 1001 |
| Batch of customer IDs (1–100) | Empty; normal; too many | 0, 1, 100, 101 |

### Load-test SLA (R32)

- **Run:** from the developer machine against `https://api.edai.<domain>` ("local testing" in the rubric), with a ramp to 50 users.
- **SLA targets** (`ASSUMPTION`, final values set after the first baseline): p95 < 300 ms, error rate < 1%, throughput reported in req/s.
- **Output:** the HTML report is committed as evidence. An extra run during a rolling update proves R18.

## Dependencies

- Jenkins on the VM (T05), the Vault plugin configuration (T52).
- Artifact Registry.
- GKE access from the VM (authorized networks already include `ops_cidr`).
- Langfuse prompts created.
- The services under test (P3, P6, P7).

## Implementation tasks

| Task | Content |
|---|---|
| T40 | Test suites |
| T41 | Locust |
| T52 | Jenkins base |
| T53 | RAG pipeline |
| T54 | Data agent |
| T55 | Coordinator |
| T56 | Stream jobs |
| T57 | OPTIONAL ML |

## Technology choices

| Need | Choice | Why |
|---|---|---|
| CI server | Jenkins (rubric) | Already provisioned by Ansible |
| Mutation | mutmut (rubric) | — |
| Property-based | Hypothesis + CrossHair (rubric) | — |
| Load | Locust (rubric) | — |
| Lint | ruff | Fast; one tool for lint and format |

## Configuration requirements

- Jenkins credentials IDs (values in Vault): `git-token`, `langfuse-public`, `langfuse-secret`, `arctl-token` (if the registry requires one; `TO VERIFY`).
- Kubeconfig is obtained at runtime with `gcloud container clusters get-credentials`, through the VM service account.
- `pyproject.toml` per service: pytest, coverage and mutmut settings.

## Acceptance criteria

| Row | Criterion |
|---|---|
| R33–R36 | Each Jenkinsfile has at least one green run with all stages, plus one run where the smoke check fails and a rollback happens (at least one pipeline) |
| R28 | Coverage report ≥ 90% for service code; test files show fixtures and mocks |
| R29 | Parametrized EP/BVA cases with readable IDs |
| R30 | CI log shows mutmut limited to changed files, score > 80% |
| R31 | Hypothesis tests with the CrossHair backend pass |
| R32 | Locust HTML report committed, with the SLA met or the gap explained |

## Expected evidence

Screenshots and links for:
- Jenkins stage view of each pipeline, and a log excerpt of a masked Vault credential;
- the coverage HTML summary and the mutmut summary;
- pytest output for the Hypothesis/CrossHair tests;
- the Locust HTML file;
- links to each Jenkinsfile and one test file per technique.

These go into `docs/edai2/cicd-testing.md` (planned).
