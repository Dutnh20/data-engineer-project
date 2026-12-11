# 16 — Requirement Traceability Matrix

## Conventions

- **Scope:** every row of sheet `edai-2 (50%)`: R02 (README rules, 0 points) and R03–R57 (100 points). IDs and points match 01.
- **Paths:**
  - linked paths exist today;
  - paths in backticks marked `(planned)` do not exist yet (see 12);
  - "01"–"15" refer to the documents in this folder.
- **Status** uses the legend from 02: `Done (evidence)`, `Drafted, unverified`, `Needs rework`, `Interrupted`, `Not started`.
  - No EDAI-2 row is `Done (evidence)` yet, because nothing has been deployed.
- **Evidence** names what will prove the row. Its final location is `docs/edai2/evidence/` (planned); the checklist is in 14.

## Matrix

| Req | Requirement (short) | Pts | Tasks | Code location | Config location | Doc location | Test case | Evidence | Status |
|---|---|---|---|---|---|---|---|---|---|
| R02 | README / docs rules (enforced by R55) | 0 | T65 | All new code (docstrings) | — | [README.md](../../README.md), `docs/edai2/` (planned) | Docstring lint on new code (rule set `TO VERIFY`); link check | README with deployable-unit diagram, ToC, repo structure | Not started |
| R03 | LLM platform per the llm-d quickstart | 2 | T27, T28 | [llm/](../../llm/) (reused) | llm-d overlay in `infra/k8s/llm/` (planned); [helm/llm-server/](../../helm/llm-server/) to retire | 03, 04; [docs/edai2_llm_platform.md](../edai2_llm_platform.md) | Router `/v1/models` and chat smoke | Router + vLLM pods; request through the router | Needs rework |
| R04 | Custom model (LoRA) | 2 | T30 | [llm/](../../llm/) | [infra/k8s/llm/jobs/train-lora.yaml](../../infra/k8s/llm/jobs/train-lora.yaml) | [docs/edai2_llm_platform.md](../edai2_llm_platform.md) | [tests/test_llm.py](../../tests/test_llm.py) (dataset, loss masking) | Training log; adapters in `/v1/models` | Drafted, unverified |
| R05 | agentgateway security and policy | 1 | T29 | — | [infra/k8s/llm/agentgateway.yaml](../../infra/k8s/llm/agentgateway.yaml) | 08 | Negative tests 401 / 429 / 451 | Responses + policy YAML | Drafted, unverified |
| R06 | Benchmark and optimize | 2 | T31 | [llm/bench_summary.py](../../llm/bench_summary.py) | [infra/k8s/llm/jobs/bench.yaml](../../infra/k8s/llm/jobs/bench.yaml) | 13, 14 | [tests/test_llm.py](../../tests/test_llm.py) (`result_line`, table) | Baseline vs optimized table | Drafted, unverified |
| R07 | Global ModelConfig through the gateway | 2 | T34 | — | [infra/k8s/llm/kagent-modelconfig.yaml](../../infra/k8s/llm/kagent-modelconfig.yaml) | 07 | Agent reply via gateway | Gateway log line with client `kagent` | Drafted, unverified |
| R08 | Agent registry + UI | 2 | T50 | — | `agents/*/registry.yaml` (planned) | 07 | `arctl get agents` | Registry UI screenshot | Not started |
| R09 | RAG pipeline to Feast + DataHub lineage | 2 | T16, T18 | `edai_generator` `rag-corpus`, `pipelines/rag/` (planned) | `airflow/dags/edai_rag_pipeline.py` (planned) | 05 | `tests/test_rag_corpus.py`, `tests/test_rag_chunk.py` (planned) | DAG run; `rag_report.json`; vector search | Not started |
| R10 | Data governance | 2 | T21 | `pipelines/rag/` emit task (planned), reusing [spark_jobs/datahub_emit.py](../../spark_jobs/datahub_emit.py) | DataHub values (planned) | 05 | DataHub assertions | Lineage, assertions, ownership | Not started |
| R11 | Incremental materialization | 2 | T17, T19 | `feature_repo/` (planned) | `airflow/dags/edai_feast_materialize.py` (planned) | 05 | DAG import test in [tests_airflow/](../../tests_airflow/) | Two runs with row counts | Not started |
| R12 | Streaming push to offline + online | 2 | T20 | `spark_jobs/stream_features_push.py` (planned), reusing [spark_jobs/dp4_stream_to_silver.py](../../spark_jobs/dp4_stream_to_silver.py) | `helm/stream-push/` (planned) | 05 | Batch-to-push mapping test in [tests_spark/](../../tests_spark/) | Event → online → offline | Not started |
| R13 | KFP pipeline ≥ 4 steps | 2 | T23, T24 | `ml/pipelines/` (planned) | KFP install (planned) | 06 | `ml/tests/test_labels.py`, `ml/tests/test_split.py` (planned) | KFP run graph | Not started |
| R14 | MLflow model + data versioning, auto tags | 2 | T22, T25 | `ml/pipelines/` register step (planned) | `infra/k8s/ml/` (planned) | 06 | `ml/tests/test_promotion.py` (planned) | Versions, datasets, aliases | Not started |
| R15 | KServe, model inside image | 2 | T26 | `ml/predictor/` (planned) | `infra/k8s/ml/` InferenceService (planned) | 06 | `ml/tests/test_predictor.py` (planned) | `:predict` response; image tag | Not started |
| R16 | FastAPI + Pydantic + probes | 1 | T35, T36 | `services/common/edai_service/`, `services/feature-mcp/` (planned) | `helm/feature-mcp/` (planned) | 07, 09 | `services/feature-mcp/tests/test_api.py` (planned) | OpenAPI page; probe config | Not started |
| R17 | Async implementation | 1 | T35, T36 | Same | — | 09 | Async tests (`pytest-asyncio`) | Code links | Not started |
| R18 | MCP via Helm, rolling update, auto fallback | 2 | T39 | `services/*` (planned) | `helm/*-mcp/` (planned) | 08 | Broken-tag rollback; fallback unit test | Locust graph during rollout | Not started |
| R19 | Agent 1 using the MCP tool, multi-replica + KEDA | 2 | T44, T45, T48 | — | `agents/harness.yaml`, `agents/keda/` (planned) | 07 | Scale test | Replica graph | Not started |
| R20 | Agent 1 sandbox | 1 | T44, T45 | — | `agents/harness.yaml` (planned) | 07 | Denied egress test | Runtime class + denied egress | Not started |
| R21 | Publish Agent 1 | 1 | T45, T50, T54 | — | `agents/data-agent/registry.yaml` (planned) | 07 | `arctl get` | Registry entry | Not started |
| R22 | Agent 2 (online features, ML tool, RAG tool) | 8 | T37, T38, T46 | `services/ml-mcp/`, `services/rag-mcp/` (planned) | `agents/ml-rag-agent/` (planned) | 07 | Golden conversation | Transcript with 3 tools + trace | Not started |
| R23 | MCP gateway | 2 | T43 | — | `infra/k8s/gateways/` (planned) | 08 | Allowed / denied tool calls | 200 vs 403; blocked direct call | Not started |
| R24 | A2A gateway | 2 | T47 | `a2a-delegate` only if the K-03 fallback is used (planned) | `infra/k8s/gateways/` (planned) | 07, 08 | Two-hop trace; blocked direct call | Jaeger trace | Not started |
| R25 | Coordinator multi-replica + KEDA | 2 | T47, T48 | — | `agents/coordinator/`, `agents/keda/` (planned) | 07 | Scale test | Replica graph | Not started |
| R26 | Publish coordinator | 2 | T50, T55 | — | `agents/coordinator/registry.yaml` (planned) | 07 | `arctl get` | Registry entry | Not started |
| R27 | Warm-up / fleet (Substrate) | 2 | T49 | — | `agents/harness.yaml` (planned) | 07 | Cold vs warm timing | Timing table | Not started |
| R28 | Coverage > 90% with fixtures and mocks | 1 | T40 | `services/*/tests/` (planned) | `pyproject.toml` per service (planned) | 09 | Coverage gate | Coverage report | Not started |
| R29 | EP + BVA | 2 | T40 | `services/feature-mcp/tests/test_validation.py`, `ml/tests/test_promotion.py` (planned) | — | 09 | Parametrized `ep-*` / `bva-*` cases | pytest output | Not started |
| R30 | mutmut > 80% on changed code | 2 | T40, T54 | — | `[tool.mutmut]` (planned) | 09 | CI mutation stage | mutmut summary | Not started |
| R31 | Hypothesis idempotency + CrossHair | 2 | T40 | `services/ml-mcp/tests/test_idempotency.py`, `ml/tests/test_predictor.py` (planned) | — | 09 | Property tests | pytest output | Not started |
| R32 | Locust HTML SLA | 2 | T41 | `loadtest/locustfile.py` (planned) | — | 09 | Locust run | HTML report | Not started |
| R33 | CI/CD RAG pipeline | 2 | T53 | `jenkins/rag-pipeline.Jenkinsfile` (planned) | [infra/ansible/roles/jenkins/](../../infra/ansible/roles/jenkins/) | 09 | DAG smoke stage | Stage view | Not started |
| R34 | CI/CD MCP + data agent, Langfuse prompt | 2 | T54 | `jenkins/data-agent.Jenkinsfile` (planned) | Langfuse prompts | 09 | Prompt-version check | Stage view; version match | Not started |
| R35 | CI/CD coordinator | 2 | T55 | `jenkins/coordinator.Jenkinsfile` (planned) | — | 09 | Multi-step smoke | Stage view | Not started |
| R36 | CI/CD stream feature jobs | 2 | T56 | `jenkins/stream-features.Jenkinsfile` (planned) | `helm/stream-push/` (planned) | 09 | Event smoke | Stage view | Not started |
| R37 | Grafana behind NGINX | 2 | T07, T08 | — | [infra/k8s/ingress/virtualservers.yaml](../../infra/k8s/ingress/virtualservers.yaml) | 08 | `curl` 401 / 200 | Screenshot via HTTPS | Drafted, unverified |
| R38 | Kibana behind NGINX | 2 | T09 | — | `infra/k8s/observability/` (planned), ingress | 08, 10 | `curl` 401 / 200 | Screenshot | Not started |
| R39 | Jaeger behind NGINX | 2 | T10 | — | Same | 08, 10 | `curl` 401 / 200 | Screenshot | Not started |
| R40 | Agent test UI behind NGINX | 2 | T51 | — | Ingress `agents.` (planned) | 07, 08 | Login + chat | Screenshot | Not started |
| R41 | Registry UI behind NGINX | 2 | T50 | — | Ingress `registry.` (planned) | 07, 08 | Login | Screenshot | Not started |
| R42 | Basic auth + rate limit | 2 | T08 | — | [infra/k8s/ingress/policies.yaml](../../infra/k8s/ingress/policies.yaml) | 08 | 401 / 429 tests | Responses | Drafted, unverified |
| R43 | Domain + HTTPS for the Web API | 1 | T42 | — | Ingress `api.` (planned); [infra/terraform/](../../infra/terraform/) `dns` | 08 | Certificate check | Browser certificate | Not started |
| R44 | Terraform | 1 | T04 | — | [infra/terraform/](../../infra/terraform/) | 04; [docs/edai2_infrastructure_design.md](../edai2_infrastructure_design.md) | `terraform validate` | Plan no-diff; console | Drafted, unverified |
| R45 | Ansible roles | 1 | T05 | — | [infra/ansible/](../../infra/ansible/) | 04 | `ansible-lint` | Play recap | Drafted, unverified |
| R46 | Web API metrics | 1 | T58 | `services/common/edai_service/` (planned) | Dashboard JSON (planned) | 10 | Dashboard during Locust | Screenshot | Not started |
| R47 | Compute telemetry | 1 | T07, T59 | — | [infra/helm/values/kube-prometheus-stack.yaml](../../infra/helm/values/kube-prometheus-stack.yaml) | 10 | Targets `up` | Screenshot | Drafted, unverified |
| R48 | Logs | 1 | T09, T60 | JSON log formatter in `services/common/` (planned) | `infra/k8s/observability/` (planned) | 10 | Search by `trace_id` | Kibana screenshot | Not started |
| R49 | Traces | 1 | T10, T60 | OTel set-up in `services/common/` (planned) | Same | 10 | End-to-end trace | Jaeger screenshot | Not started |
| R50 | LLM telemetry | 2 | T32 | — | [infra/k8s/llm/llm-telemetry-dashboard.json](../../infra/k8s/llm/llm-telemetry-dashboard.json) | 10 | Dashboard JSON test in [tests/test_llm.py](../../tests/test_llm.py); live check | Dashboard screenshot | Drafted, unverified |
| R51 | Agent telemetry | 2 | T61 | Tool-call wrapper in `services/common/` (planned) | `edai-agents` dashboard (planned) | 10 | Counter unit test | Dashboard screenshot | Not started |
| R52 | A/B agents with different model configs | 1 | T62 | `agent-ab-eval` Job (planned) | `agents/data-agent/` arms a/b, ModelConfig `edai-variant-b` (planned) | 10 | Eval Job | A/B row + summary | Not started |
| R53 | A/B LLM versions | 1 | T33 | [llm/ab_eval.py](../../llm/ab_eval.py) | [infra/k8s/llm/agentgateway.yaml](../../infra/k8s/llm/agentgateway.yaml) (weighted route), [infra/k8s/llm/jobs/ab-eval.yaml](../../infra/k8s/llm/jobs/ab-eval.yaml) | 10 | [tests/test_llm.py](../../tests/test_llm.py) | A/B panels + eval summary | Drafted, unverified |
| R54 | Vault | 1 | T05, T06, T52 | — | [infra/ansible/roles/vault/](../../infra/ansible/roles/vault/), [infra/k8s/base/secret-store.yaml](../../infra/k8s/base/secret-store.yaml) | 08 | ExternalSecret sync | Paths (no values); sync status | Drafted, unverified |
| R55 | README and docs rules | 2 | T65 | — | — | README, `docs/edai2/` (planned) | Link check | Final docs | Not started |
| R56 | Novel idea 1: Ragas quality gate | 2 | T63 | `pipelines/rag/eval/` (planned) | Jenkins stage | 11 | Gate unit test | Blocked and passing runs | Not started |
| R57 | Novel idea 2: Chaos Mesh experiments | 2 | T64 | — | `chaos/` (planned) | 11 | Experiments E1–E4 | Results table | Not started |

## Summary

| Status | Rows (R03–R57) | Points |
|---|---|---|
| Done (evidence) | 0 | 0 |
| Drafted, unverified | 12 | 18 |
| Needs rework | 1 | 2 |
| Interrupted | 0 | 0 |
| Not started | 42 | 80 |
| **Total** | **55** | **100** |

R02 (0 points) is `Not started` for its EDAI-2 part.

**Mapping coverage:**
- Every row R02–R57 has at least one task, a doc location and a planned test or check.
- No rubric row is left unmapped.

**Rows that depend on an open clarification** (01, "NEEDS CLARIFICATION"):

| Clarification | Rows |
|---|---|
| L4 quota | R03, R04, R06 |
| Domain | R37–R43 |
| Grader acceptance of Substrate sandboxing | R20 |

That makes 11 rows. The question of the missing `DE(4)` workbook applies to all rows.
