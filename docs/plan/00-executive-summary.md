# 00 — Executive Summary (EDAI-2 Plan)

Planning date: 2026-12-11. Rubric: `EDAI K11 - DE.xlsx`, sheet `edai-2 (50%)`, 55 scored rows (R03–R57, 100 points) plus the README rules (R02).
This folder is a **plan only**: no code, Compose or Kubernetes changes were made while writing it.

## Domain

- **Business:** a simulated Vietnamese online shop with customers, products, orders, payments and clickstream. All data is 100% synthetic.
- **What EDAI-1 already built** (local Docker Compose; done with evidence):
  - the data generator;
  - the MinIO lakehouse (Bronze/Silver/Gold);
  - Spark and Flink jobs, Kafka streaming;
  - Airflow, the dbt warehouse;
  - DataHub lineage.
- **What EDAI-2 adds** on Google Kubernetes Engine (GKE), as an AI platform:
  - **Agents** that answer questions about customers and policies, from online features, RAG over shop policy documents, and a purchase-propensity model.
  - A **self-hosted LLM** with a custom LoRA model.
  - Gateways, CI/CD, observability, A/B testing and security around them.

## Objectives

1. Meet every rubric row with deployable code and committed evidence. Each row is traced in 16.
2. Reuse EDAI-1 code and the drafted EDAI-2 Parts A/B wherever they fit; rework only where they conflict with the rubric (R03 llm-d).
3. Keep every claim honest: a row is `Done (evidence)` only when its proof is committed.

## Architecture at a glance

```mermaid
flowchart LR
    U["User / grader"] -->|"1. HTTPS"| NG["NGINX Ingress<br/>(TLS, basic auth, rate limit)"]
    NG -->|"2. UIs"| UI["Grafana · Kibana · Jaeger<br/>kagent UI · registry UI"]
    NG -->|"3. Web API"| FM["feature-mcp"]
    NG -->|"4. chat"| CO["Coordinator agent"]
    CO -->|"5. A2A via gateway"| AG["agentgateway<br/>(LLM · MCP · A2A)"]
    AG -->|"6. delegate"| A1["Agent 1<br/>Data / RAG"]
    AG -->|"6. delegate"| A2["Agent 2<br/>ML + RAG"]
    A1 -->|"7. tools via gateway"| AG
    A2 -->|"7. tools via gateway"| AG
    AG -->|"8. MCP"| FM
    AG -->|"8. MCP"| RM["rag-mcp"]
    AG -->|"8. MCP"| MM["ml-mcp"]
    AG -->|"9. LLM"| LD["llm-d router → vLLM<br/>Qwen3-4B + LoRA"]
    FM -->|"10. online features"| FS["Feast<br/>(pgvector online, Parquet offline)"]
    RM -->|"10. vector search"| FS
    MM -->|"11. predict"| KS["KServe<br/>purchase model"]
    AF["Airflow (RAG + materialize)"] -->|"12. write"| FS
    SP["Stream push job"] -->|"13. push"| FS
    KF["KFP → MLflow"] -->|"14. model image"| KS
```

**Legend:**
- Steps 1–9 are the request path; steps 10–14 are the data and model paths.
- The full set of 8 diagrams, with deployment, security and CI/CD, is in 03.

## Key decisions

| Decision | Choice | Where |
|---|---|---|
| Runtime | GKE Standard (4 pools: `platform`, `serving`, `agents` with gVisor, `gpu` 0–2 × L4) + VM `edai-ops` for Jenkins, Vault, Langfuse | 04 |
| LLM | llm-d router (standalone) → vLLM v0.34.0 (the version llm-d v1.1.0 tests), Qwen3-4B-Instruct-2507 + LoRA `edai-sql-v1`/`v2`, behind agentgateway | 03, 08 |
| Agents | kagent 1.x on Agent Substrate (sandbox, warm pools, snapshots); agentregistry as a **catalog only** (user decision) | 07 |
| Gateways | NGINX is the only external entry; agentgateway is the only internal path for LLM, MCP and A2A traffic | 08 |
| Features | Feast: pgvector online store, Parquet-on-MinIO offline store, SQL registry; incremental materialization; streaming push | 05 |
| RAG corpus | Synthetic Vietnamese policy and product text (user decision) | 05 |
| ML | 7-day purchase propensity; KFP → MLflow (aliases) → KServe Standard mode, model inside the image | 06 |
| Service mesh | Not installed (`NOT A RUBRIC ITEM`); NetworkPolicy + gateway auth instead | 08 |
| Novel ideas | N1 Ragas RAG-quality CI gate; N2 Chaos Mesh resilience experiments | 11 |

## Stack and versions

| Status | Versions |
|---|---|
| Verified in this session | agentgateway v1.8.1, kagent CRDs 1.0.1, cert-manager v1.21.3, External Secrets 2.15.0, kube-prometheus-stack 95.0.0, PushGateway 3.11.2, F5 NGINX Ingress chart 2.9.2, Gateway API v1.7.0, Terraform Google provider 7.46.2 |
| Pinned in T03 (2026-12-11) | Everything else, including llm-d v1.1.0, vLLM v0.34.0, kagent 1.0.1 + Substrate 1.0.0, Feast 0.69.0, KServe v0.21.0, KFP 2.18.3, Airflow 3.2.2; full table and decisions D1–D12 in [docs/edai2/infrastructure.md](../edai2/infrastructure.md) |
| Still open | GKE versions per channel and L4 zones (T01, by `gcloud`), KEDA on WorkerPool (T48), weighted A2A split (T62) |

The complete list is in 04 §6 and 15.

## Current state (from 02)

| Area | State |
|---|---|
| EDAI-1 | Complete with evidence. The one gap is the 100 GB validation run, which was `Interrupted` |
| EDAI-2 Parts A/B | Drafted and statically verified (Terraform, Ansible, base manifests, LLM gateway, LoRA/bench/A/B code, dashboard), never deployed. `helm/llm-server` needs rework to llm-d |

**Rubric position** (from 16):

| Status | Rows | Points |
|---|---|---|
| Drafted, unverified | 12 | 18 |
| Needs rework | 1 | 2 |
| Not started | 42 | 80 |

## Phases (detail in 13)

| Phase | Content |
|---|---|
| P0 | Access, quota, domain, commit, version checks |
| P1 | Foundation: Terraform, Ansible, Vault, cluster base, NGINX/TLS, logs, traces |
| P2 | Data services on GKE |
| P3 | Feast and RAG |
| P4 | ML platform |
| P5 | LLM platform on llm-d |
| P6 | MCP servers, Web API, tests, MCP gateway |
| P7 | Agent platform |
| P8 | Jenkins CI/CD |
| P9 | Telemetry and A/B |
| P10 | Novel ideas, docs, evidence |

- **Effort:** 66 tasks, 76.5 person-days (`estimate`).
- **Critical path:** access → cluster → Feast → MCP servers → MCP gateway → agents → coordinator CI/CD.

## Deliverables

- Code and configuration in the target layout (12).
- Final docs in `docs/edai2/`, one per area, plus an updated README (R55).
- Evidence (screenshots, logs, HTML reports) per rubric row (14).

## Top risks (detail in 15)

| Rank | Risk |
|---|---|
| 1 | kagent 1.x on GKE, which needs Kubernetes ≥ 1.37 |
| 2 | 2 × L4 quota |
| 3 | Tool-use quality of a 4B model |
| 4 | No native A2A tool in kagent 1.x (confirmed in T03; in-house `a2a-delegate` tool) |
| 5 | Feast vector search is still labelled alpha |

## Open questions (`NEEDS CLARIFICATION`)

1. GCP project, billing and the 2 × L4 quota.
2. The domain name.
3. Whether Substrate sandboxing is accepted for R20, since the rubric's sandbox link returns 404.
4. Whether `EDAI K11 - DE(4).xlsx` differs from the workbook used.

## Document index

| File | Content |
|---|---|
| [01-requirement-analysis.md](01-requirement-analysis.md) | Every rubric row with points and acceptance criteria |
| [02-current-state-audit.md](02-current-state-audit.md) | What exists, with evidence |
| [03-target-architecture.md](03-target-architecture.md) | 8 architecture diagrams |
| [04-infrastructure-plan.md](04-infrastructure-plan.md) | Services, cluster, VM, network, storage, charts, IaC, secrets |
| [05-data-platform-plan.md](05-data-platform-plan.md) | RAG corpus and pipeline, Feast, streaming, governance |
| [06-ml-platform-plan.md](06-ml-platform-plan.md) | KFP, MLflow, KServe |
| [07-agent-platform-plan.md](07-agent-platform-plan.md) | kagent 1.x, Substrate, agents, registry, Langfuse |
| [08-gateway-and-security-plan.md](08-gateway-and-security-plan.md) | NGINX, agentgateway, auth, Vault, rolling update |
| [09-cicd-and-testing-plan.md](09-cicd-and-testing-plan.md) | Jenkins pipelines and the test plan |
| [10-observability-and-ab-testing.md](10-observability-and-ab-testing.md) | Metrics, logs, traces, LLM and agent telemetry, A/B |
| [11-novel-ideas.md](11-novel-ideas.md) | Ragas gate, Chaos Mesh |
| [12-repository-structure.md](12-repository-structure.md) | Target repository layout |
| [13-implementation-roadmap.md](13-implementation-roadmap.md) | Tasks T01–T66, lanes, milestones |
| [14-deployment-and-verification.md](14-deployment-and-verification.md) | Deployment order, checks, evidence checklist |
| [15-risk-and-dependency-register.md](15-risk-and-dependency-register.md) | Risks K-01–K-29, dependencies |
| [16-requirement-traceability-matrix.md](16-requirement-traceability-matrix.md) | Row → task, code, config, doc, test, evidence, status |
