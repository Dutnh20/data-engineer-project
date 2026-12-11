# 01 — Requirement Analysis

Source of truth: workbook `EDAI K11 - DE.xlsx`, sheet **`edai-2 (50%)`**. The workbook lives outside the repository, at
`D:\edai-k11-cw\rubic\`.

`ASSUMPTION`: the prompt names `EDAI K11 - DE(4).xlsx`, but no file with that name exists. This sheet is assumed to be identical to the one the prompt meant.
No other sheet (`edai-1 (50%)`, `rubic final-coursework`) is used as a requirement source.

## How to read this document

- **ID** = `R` + the Excel row number. `R22`, for example, is row 22 of the sheet, so a reviewer can jump straight to the cell.
- **Points** come from column E. The 55 scored rows (R03–R57) add up to **100**.
  R02 is the README rule block in cell A2. It has no points of its own; R55 scores it.
- **Priority** is a planning label, `ARCHITECTURE DECISION`, not something from the rubric:
  - `High`: worth 2 points or more, or blocks other requirements;
  - `Medium`: worth 1 point and blocks nothing;
  - `Low`: has no points of its own.
- **Acceptance criteria** combine two things. Column D of the sheet gives the deliverable. The rest are measurable checks
  added by this plan to make the deliverable testable; they are marked "(plan)".
- **Tutorial links** come from the cell hyperlinks. `docs/rubric_raw.txt` lost them when it was extracted.

## Requirements

| ID | Rubric Section | Requirement (RUBRIC REQUIREMENT) | Points | Priority | Acceptance Criteria |
|---|---|---|---:|---|---|
| R02 | README & documentation rules | README introduces the business domain and a high-level deployment diagram. It has Repo Structure and a Table of Contents. Every function and class has a docstring, and every file has a header description. Each diagram box is a deployable unit (an SDK is not). Arrows follow data flow, carry a description and are numbered per flow; dashed arrows only for non-main flows. All docs go in `docs/`, linked from the README; screenshots sit inside docs with explanations; one doc per major part (e.g. `IaC.md`, `Security.md`). | 0 | Low | Scored under R55. (plan) A lint script finds no missing module, function or class docstrings in new code. Every image in `docs/` is referenced by a doc. |
| R03 | Deploy LLM inference platform + custom model & agentgateway | Deploy an LLM inference platform following the **llm-d quickstart** (https://llm-d.ai/docs/getting-started/quickstart). | 2 | High | Deliverable: doc on setup and benchmark results. (plan) llm-d router and vLLM pods Ready on GKE; `POST /v1/chat/completions` through the router returns 200. |
| R04 | Deploy LLM inference platform + custom model & agentgateway | Set up a custom LLM model. | 2 | High | (plan) A custom model is served by name, e.g. LoRA `edai-sql-v1`/`v2`. The doc shows training config, data provenance and a sample response. |
| R05 | Deploy LLM inference platform + custom model & agentgateway | Set up agentgateway (https://agentgateway.dev/) for agents, with appropriate security and policy. | 1 | High | (plan) Requests without a key get 401; a PII prompt is rejected; over-limit traffic gets 429. The policies are linked YAML. |
| R06 | Deploy LLM inference platform + custom model & agentgateway | Benchmark the model server and optimize the platform. | 2 | High | Deliverable: benchmark results in the doc. (plan) At least two configurations compared on the same workload (req/s, TTFT, TPOT, E2E), with the conclusion drawn from the measured numbers. |
| R07 | Global model config | Deploy one global model config that all Agents can use, following the kagent BYO OpenAI-compatible guide (https://kagent.dev/docs/kagent/supported-providers/byo-openai). It must reach the inference platform through agentgateway. | 2 | High | Deliverable: doc linking the config code and explaining each setting. (plan) An agent answers using the ModelConfig, and the gateway logs or metrics show that request. |
| R08 | Agent registry | Deploy an agent registry following https://aregistry.ai/. | 2 | High | Deliverable: screenshot of the registry UI listing an agent, plus a link to the registry code. |
| R09 | RAG | Build a data pipeline (e.g. Airflow) with at least: pull data from text → split into chunks → store chunk embedding vectors in the feature store via Feast. | 2 | High | Deliverable: screenshot of a successful Airflow run, lineage shown in DataHub, link to the pipeline code. |
| R10 | RAG | Ensure data governance for the pipeline, as in the mini-coursework (EDAI-1). | 2 | High | (plan) DataHub shows schema, lineage raw docs → chunks → feature view, validation assertions, and ownership or tags. |
| R11 | Feature Store | Build a pipeline (e.g. Airflow) that incrementally materializes the latest data from the OFFLINE to the ONLINE store. | 2 | High | Deliverable: screenshot of a successful Airflow run, link to the code. (plan) A second run only materializes the new interval. |
| R12 | Feature Store | Deploy the jobs that push streaming features (from the mini-coursework) into the OFFLINE & ONLINE store. | 2 | High | Deliverable: screenshot of jobs running, data present, link to the code. (plan) A feature value pushed from Kafka is readable online and appears in the offline source. |
| R13 | ML Pipelines | Build a training pipeline on Kubeflow Pipelines with at least 4 steps: load data from the offline feature store, data split, model training, model evaluation. | 2 | High | Deliverable: screenshot of a successful KFP run, link to the pipeline code. |
| R14 | ML Pipelines | Store model, data and related metadata for every training run in MLflow (versioning). Automatically tag the model `latest` or `production` to automate deployment. | 2 | High | Deliverable: screenshot of the versioned model and the matching versioned data. (plan) The alias is set by the pipeline, not by hand. |
| R15 | ML Inference Service | Serve the trained model with KServe using the model-inside-image pattern. | 2 | High | Deliverable: KServe pod shown, link to the KServe YAML, screenshot of a successful call. |
| R16 | Web API (user data + chunks by ID) | A Web API that pulls user data (from the feature pipeline) and chunks (from the RAG pipeline) from the online feature store by ID (user_id, chunk_id). FastAPI + Pydantic validation + Kubernetes health checks (https://kubernetes.io/docs/concepts/workloads/pods/probes/). | 1 | Medium | (plan) Invalid input gets 422; probes are configured and pass. |
| R17 | Web API (user data + chunks by ID) | Use async for concurrent processing. | 1 | Medium | (plan) I/O-bound handlers are `async`; the load test shows concurrency above one worker's serial rate. |
| R18 | Web API (user data + chunks by ID) | Deploy it as an MCP tool to Kubernetes with Helm, rolling update and auto fallback. MCP deployment differs from a normal API (https://octopus.com/devops/kubernetes-deployments/kubernetes-rolling-deployment/). | 2 | High | (plan) `helm upgrade` performs a zero-downtime rolling update. A deliberately broken release rolls back automatically. MCP `tools/list` works through the gateway. |
| R19 | Web API (user data + chunks by ID) | Deploy one Agent that uses the MCP tool above, with multi-replica and autoscaling via KEDA (https://keda.sh/). | 2 | High | Deliverable (shared, D16): Agent in the registry, multi-replica, permissions limited by Sandbox, UI chat screenshot, link to the Agent YAML. (plan) A scale-out under load is recorded. |
| R20 | Web API (user data + chunks by ID) | Configure the Agent to run in a Sandbox for security (https://kagent.dev/docs/kagent/examples/agent-sandbox — the link now returns 404). | 1 | High | (plan) The agent runs in a gVisor sandbox class, and egress outside the allow-list is denied. |
| R21 | Web API (user data + chunks by ID) | Publish the Agent to the deployed registry for governance. | 1 | Medium | (plan) The agent entry is visible in the registry UI and via `arctl get agents`. |
| R22 | Agent 2 | Same deliverables as R16–R21 for a second Agent. It receives data from the Online Feature Store and has 2 tools: (1) call the ML Inference Service to make a prediction; (2) RAG to answer user questions from the data ingested by the RAG pipeline. | 8 | High | Deliverable: same as D16. (plan) A chat transcript shows both tools used in one conversation, with traces. |
| R23 | MCP Gateway | Use agentgateway as the entrypoint for MCP servers instead of agents connecting to MCP servers directly, with appropriate security and policy. | 2 | High | Deliverable: doc showing the MCP-gateway setup and the security and policy settings with reasons, plus a link to the YAML. (plan) A direct agent→MCP connection is blocked by NetworkPolicy. |
| R24 | A2A Gateway | Use agentgateway as the entrypoint for Agents instead of agents connecting to each other directly, with appropriate security and policy. | 2 | High | Same as R23 for A2A. |
| R25 | Coordinator Agent | Deploy one Coordinator Agent that orchestrates the two agents above, with multi-replica and KEDA autoscaling. | 2 | High | Deliverable: Agent in the registry, multi-replica, scaling shown by a test, kagent UI chat screenshot. |
| R26 | Coordinator Agent | Publish the coordinator to the registry for governance. | 2 | High | (plan) Visible in the registry UI. |
| R27 | Warm-up / Agent Fleet | Install agents in Warm Up mode to cut cost and startup time: Agent Fleet Architecture via Agent Substrate (https://kagent.dev/docs/kagent/1.x/about/architecture/agent-substrate/). | 2 | High | Deliverable: link to the Substrate setup code, and images showing that many agents are handled by few workers. (plan) Cold vs warm start time measured. |
| R28 | Validation & Verification | PR testing: unit tests with coverage > 90%, with screenshot proof of testing the Web API, using fixtures and mocks. | 1 | Medium | Deliverable: doc with test results and a link to a file using the techniques. |
| R29 | Validation & Verification | PR testing: equivalence partitioning and boundary value analysis to design parametrized test cases (reference link: share.google AI-mode page). | 2 | High | (plan) Parametrized tests whose case IDs name the partition or boundary. |
| R30 | Validation & Verification | PR testing: mutation testing with mutmut (https://mutmut.readthedocs.io/) on **changed code only**, mutation score > 80%. | 2 | High | (plan) The CI log shows mutmut limited to changed files and a score above 80%. |
| R31 | Validation & Verification | PR testing: idempotency testing with property-based testing (Hypothesis, https://hypothesis.readthedocs.io/en/latest/reference/internals.html), e.g. consistent model predictions across runs; combined with the CrossHair backend. | 2 | High | (plan) Hypothesis tests with `@settings(backend="crosshair")` (or the equivalent) pass. |
| R32 | Validation & Verification | Local testing: load-test the Web API (throughput req/s, latency) and generate a Locust HTML report as the SLA. | 2 | High | (plan) HTML report committed under `docs/`, with the SLA targets stated. |
| R33 | CI/CD | CI/CD (test + build + auto-deploy) for the data pipelines; demoing the RAG Data Pipeline is enough. All secrets live in Jenkins or a similar tool, never in code. | 2 | High | Deliverable: doc showing pipeline runs, what each step does, links to the Jenkinsfiles. |
| R34 | CI/CD | CI/CD for MCP servers & agents (build and package the MCP servers, then deploy the agent with them). The agent takes its system prompt from a prompt-management tool such as Langfuse. This row covers the data-pulling agent. | 2 | High | (plan) The deployed agent's system prompt matches the Langfuse `production` version. |
| R35 | CI/CD | Same as R34 for the coordinator agent. | 2 | High | Same as R34. |
| R36 | CI/CD | CI/CD for the stream feature jobs (to OFFLINE & ONLINE store). | 2 | High | Same as R33. |
| R37 | External Routing & Gateway (NGINX) | Hide services behind the gateway: metrics UI (e.g. Grafana). | 2 | High | Deliverable: doc linking the NGINX settings. (plan) Reachable only through the NGINX host. |
| R38 | External Routing & Gateway (NGINX) | Logs UI (e.g. Kibana) behind NGINX. | 2 | High | Same as R37. |
| R39 | External Routing & Gateway (NGINX) | Traces UI (e.g. Jaeger) behind NGINX. | 2 | High | Same as R37. |
| R40 | External Routing & Gateway (NGINX) | UI to test agents (kagent UI, https://kagent.dev/docs/kagent/getting-started/first-mcp-tool) behind NGINX. | 2 | High | Same as R37. |
| R41 | External Routing & Gateway (NGINX) | Agent registry UI behind NGINX. | 2 | High | Same as R37. |
| R42 | External Routing & Gateway (NGINX) | Basic authentication (username/password) and rate limit at the gateway for the agent test UI. | 2 | High | (plan) 401 without credentials, 429 when the limit is exceeded. |
| R43 | External Routing & Gateway (NGINX) | Set up a domain and HTTPS for the data-pulling Web API (reference project: https://github.com/VuHuy-cse-9/prompt-guardrail-ml-system). | 1 | Medium | (plan) Valid certificate on `api.<domain>`; HTTP redirects to HTTPS. |
| R44 | IaC | Terraform for GKE and other cloud services, with folders split per service (layout reference: ajdevopssolutions Medium article). | 1 | Medium | Deliverable: images of the Terraform and Ansible code having run. |
| R45 | IaC | Ansible to configure and deploy services on a VM, split into roles. | 1 | Medium | Same as R44. |
| R46 | Observability | Web API metrics: req/s, number of requests, number of failures, etc. | 1 | Medium | Deliverable: doc showing the telemetry. |
| R47 | Observability | Compute telemetry (CPU, RAM, disk, network) collected and visualized with Prometheus + Grafana or similar. | 1 | Medium | Same as R46. |
| R48 | Observability | The same for logs. | 1 | Medium | (plan) Logs searchable by service and trace ID. |
| R49 | Observability | The same for traces. | 1 | Medium | (plan) An end-to-end trace spans gateway → service. |
| R50 | Observability | LLM telemetry, at least: token metrics (input, output, total tokens per request), total round-trip time per generation, TTFT, and how often prompts are caught by the PII safety check. | 2 | High | (plan) One dashboard panel per metric. |
| R51 | Observability | Agent telemetry, at least: number of calls to each agent, number of calls to each MCP tool, and failures for each tool call. | 2 | High | (plan) One dashboard panel per metric. |
| R52 | A/B Testing | When deploying a new model, A/B test it instead of replacing the old one: run an A/B test of agents with different model configs and monitor them. | 1 | Medium | Deliverable: doc on how A/B is implemented and what the dashboard looks like. |
| R53 | A/B Testing | A/B test different LLM versions on the LLM inference platform. | 1 | Medium | Same as R52. |
| R54 | Security | Centralize secret management with HashiCorp Vault or similar, so it is used across the whole organization. | 1 | Medium | Deliverable: doc proving Vault is used. |
| R55 | Repository Design | README.md and documentation follow the rules in cell A2 (R02). | 2 | High | (plan) R02 checklist passes. |
| R56 | Novel ideas | Idea 1: a tool or technique **not covered** in EDAI. | 2 | High | Deliverable: doc on the idea plus proof that it worked. |
| R57 | Novel ideas | Idea 2. | 2 | High | Same as R56. |

**Total points R03–R57: 100.** Breakdown by area:

| Area | Rows | Points |
|---|---|---:|
| LLM platform | R03–R06 | 7 |
| Model config | R07 | 2 |
| Registry | R08 | 2 |
| RAG | R09–R10 | 4 |
| Feature store | R11–R12 | 4 |
| ML | R13–R15 | 6 |
| Web API and agent 1 | R16–R21 | 8 |
| Agent 2 | R22 | 8 |
| Gateways | R23–R24 | 4 |
| Coordinator and fleet | R25–R27 | 6 |
| Testing | R28–R32 | 9 |
| CI/CD | R33–R36 | 8 |
| NGINX | R37–R43 | 13 |
| IaC | R44–R45 | 2 |
| Observability | R46–R51 | 8 |
| A/B | R52–R53 | 2 |
| Vault | R54 | 1 |
| Repository | R55 | 2 |
| Novel ideas | R56–R57 | 4 |

## Deliverables extracted from column D

| Rows | Deliverable text, summarized |
|---|---|
| R03–R06 | Document the setup, the benchmark and the results achieved after benchmarking |
| R07 | Document linking the config code and explaining what was configured |
| R08 | Screenshot of the registry UI with an agent, plus a link to the registry code |
| R09–R10 | Screenshot of the successful Airflow pipeline, DataHub lineage, link to the pipeline code |
| R11 | Screenshot of the successful Airflow pipeline, link to the code |
| R12 | Screenshot of the jobs running successfully and the data present, link to the jobs' code |
| R13 | Screenshot of the successful KFP run, link to the pipeline code |
| R14 | Screenshot of the versioned and stored model, and of the corresponding versioned data |
| R15 | KServe pod, link to the KServe YAML, screenshot of a successful call |
| R16–R21 | Agent in the registry, deployed multi-replica, permissions limited by Sandbox, UI chat screen, link to the Agent YAML |
| R22 | Same as R16–R21 |
| R23 | Document the agentgateway MCP-gateway setup, the security and policy settings and why they were chosen, link to the YAML |
| R24 | Same as R23 |
| R25–R26 | Agent in the registry, multi-replica, able to scale (test evidence), kagent UI chat |
| R27 | Link to the Substrate setup code, images showing many agents handled with few workers |
| R28–R32 | Test results and links to files using each technique (one file per technique is enough) |
| R33–R36 | CI/CD pipelines that ran, what each step does, links to the Jenkinsfiles |
| R37–R43 | Links to the NGINX settings showing how each was set up |
| R44–R45 | Images of the Terraform and Ansible code having run |
| R46–R51 | Telemetry shown in documents |
| R52–R53 | How A/B is implemented, and the dashboard |
| R54 | Proof that Vault is used |
| R56–R57 | Document each idea plus proof that it worked |

## Tutorial and reference links found in the sheet

| Cell | Link | Used for |
|---|---|---|
| A2, B55 | http://readme.md/ (generic link) | R02, R55 |
| A3 | https://llm-d.ai/docs/getting-started/quickstart | R03 |
| C5, B23, B24 | https://agentgateway.dev/ | R05, R23, R24 |
| A7 | https://kagent.dev/docs/kagent/supported-providers/byo-openai | R07 |
| A8 | https://aregistry.ai/ | R08, R21, R26, R41 |
| C16 | https://kubernetes.io/docs/concepts/workloads/pods/probes/ | R16 |
| C18 | https://octopus.com/devops/kubernetes-deployments/kubernetes-rolling-deployment/ | R18 |
| C19, C25 | https://keda.sh/ | R19, R25 |
| C20 | https://kagent.dev/docs/kagent/examples/agent-sandbox (**404 as of 2026-12-11**) | R20 |
| A27 | https://kagent.dev/docs/kagent/1.x/about/architecture/agent-substrate/ | R27 |
| C29 | https://share.google/aimode/tqb9NTql5vzv4BD9J | R29 |
| C30 | https://mutmut.readthedocs.io/ | R30 |
| C31 | https://hypothesis.readthedocs.io/en/latest/reference/internals.html | R31 |
| C40 | https://kagent.dev/docs/kagent/getting-started/first-mcp-tool | R40 |
| C43 | https://github.com/VuHuy-cse-9/prompt-guardrail-ml-system | R43 |
| B44 | Terraform directory layout (ajdevopssolutions, Medium) | R44 |

## Findings from the tutorials that shape the plan

| Finding | Consequence |
|---|---|
| llm-d v1.0 quickstart: an llm-d Router in "Standalone Mode" (built-in Envoy, prefix- and load-aware balancing) in front of vLLM. The default is 2 × `Qwen/Qwen3-32B`; GPU, CPU and other variants live in `guides/optimized-baseline/modelserver/`. | R03 requires llm-d. The existing standalone vLLM chart (`helm/llm-server/`) must be reworked; see 02 and 13. |
| agentregistry supports kagent v0.10.x only ("kagent v1.0.0 and newer are incompatible"). Agent Substrate (R27) exists only in kagent 1.x. | **User decision (2026-12-11):** kagent 1.x. agentregistry is used as a catalog: publish and UI only, no registry-driven deploy. |
| The R20 tutorial URL is dead. kagent 1.x sandboxing is a WorkerPool sandbox class (gVisor by default, or micro-VM) with default-deny egress plus `EgressPolicy`. | R20 is met with the Substrate sandbox. `NEEDS CLARIFICATION` only if the grader expects the old agent-sandbox project specifically. |
| The kagent BYO OpenAI page uses `ModelConfig` with `provider: OpenAI` and `openAI.baseUrl`. vLLM needs `--enable-auto-tool-choice --tool-call-parser`. | Already reflected in `infra/k8s/llm/kagent-modelconfig.yaml` (kagent 1.x API). |

## Items in the planning prompt that are not edai-2 rubric requirements

These items appear in the planning prompt but not in the sheet. They are labelled `NOT A RUBRIC ITEM` throughout and are never
counted as mandatory.

| Item | Treatment |
|---|---|
| Service mesh | OPTIONAL IMPROVEMENT. Recommendation: not installed; NetworkPolicy plus gateway authentication instead (see 08) |
| Distributed training | OPTIONAL IMPROVEMENT; the dataset size does not need it |
| CI/CD pipeline for ML model deployment | OPTIONAL IMPROVEMENT. It supports R14's "automate deployment" but is not a scored row |
| Agent execution latency | OPTIONAL extra metric next to R51 |
| Label merging, train/validation split | Part of R13 (data split) and of building the training dataset |
| Incremental data versioning | Partly R14 (data versioned per run) |
| DNS | Needed for R43 only |
| Docker Compose | Local development stack (EDAI-1); not scored in edai-2 |
| Feast TTL, entities, feature views | Design details serving R09, R11, R12 |

## NEEDS CLARIFICATION

1. GCP project ID, billing account, budget, and an approved quota of **2 × NVIDIA L4** in the chosen region (user decision: request 2 × L4).
2. The domain name for R43 and for the UI hosts.
3. Whether the grader accepts kagent 1.x Substrate sandboxing for R20, since the rubric's agent-sandbox link is dead.
4. Whether the missing `EDAI K11 - DE(4).xlsx` differs from `EDAI K11 - DE.xlsx`.
