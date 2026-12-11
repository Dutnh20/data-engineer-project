# 10 — Observability and A/B Testing Plan

## Objective

`RUBRIC REQUIREMENT`:

| Rows | Requirement |
|---|---|
| R46 | Web API metrics: req/s, request count, failures |
| R47 | Compute telemetry (CPU, RAM, disk, network) in Prometheus + Grafana |
| R48 | Logs collected and visualized (Kibana) |
| R49 | Traces collected and visualized (Jaeger) |
| R50 | LLM telemetry: input/output/total tokens per request, round-trip time per generation, TTFT, PII-catch frequency |
| R51 | Agent telemetry: calls per agent, calls per MCP tool, failures per tool call |
| R52 | A/B test agents with different model configs, monitored |
| R53 | A/B test LLM versions on the inference platform |
| R37–R39 | Grafana, Kibana and Jaeger behind NGINX (routing is in 08) |

`OPTIONAL IMPROVEMENT` (`NOT A RUBRIC ITEM`):
- agent execution latency (the prompt lists it; the rubric does not);
- GPU utilisation panels;
- alerting rules.

## Architecture

```mermaid
flowchart LR
    subgraph SRC["Sources (pods)"]
        NG["NGINX Ingress"]
        AGW["agentgateway proxy"]
        MCP["MCP servers<br/>feature / rag / ml"]
        KA["kagent + Substrate actors"]
        VL["llm-d router + vLLM"]
        JOB["Eval Jobs<br/>(LLM A/B, agent A/B)"]
    end
    PROM["Prometheus<br/>(kube-prometheus-stack)"]
    PGW["PushGateway"]
    FB["Fluent Bit DaemonSet"]
    ES["Elasticsearch (ECK)"]
    OC["OTel Collector"]
    JG["Jaeger"]
    GF["Grafana"]
    KB["Kibana"]

    NG -->|"M1. /metrics"| PROM
    AGW -->|"M2. /metrics"| PROM
    MCP -->|"M3. /metrics"| PROM
    VL -->|"M4. /metrics"| PROM
    JOB -->|"M5. push results"| PGW
    PGW -->|"M6. scrape"| PROM
    SRC -.->|"L1. stdout JSON logs"| FB
    FB -->|"L2. ship"| ES
    AGW -->|"T1. OTLP spans"| OC
    MCP -->|"T2. OTLP spans"| OC
    KA -->|"T3. OTLP spans (TO VERIFY)"| OC
    OC -->|"T4. export"| JG
    OC -->|"T5. span metrics"| PROM
    JG -->|"T6. store"| ES
    PROM --> GF
    ES --> KB
    JG -.->|"T7. trace link"| GF
```

**Legend:**
- **M:** metrics. **L:** logs. **T:** traces.
- The dashed `L1` edge starts at the whole source group: Fluent Bit tails container logs of every pod on the node, so it has no per-service wiring.
- All three UIs are reached only through NGINX with basic auth (08).

**Correlation rule (`ARCHITECTURE DECISION`):**
- Every in-house service logs JSON with `trace_id` and `span_id`, taken from the active OTel span.
- A Kibana search on `trace_id` therefore returns every log line of one request across services.
- The Jaeger trace view and the Kibana search share that ID.

## Components

### 1. Metrics (R46, R47)

| Signal | Source | Metric (in-house names are fixed; third-party names `TO VERIFY` live) | Dashboard |
|---|---|---|---|
| Web API req/s, count, failures, latency (R46) | `feature-mcp` REST paths; same middleware in all MCP servers | `prometheus-fastapi-instrumentator` (version `TO VERIFY`) → `http_requests_total{handler,method,status}`, `http_request_duration_seconds` | `edai-web-api` (planned): req/s by handler, error rate (5xx and 4xx separately), p50/p95/p99, in-flight |
| Edge traffic per host | NGINX Ingress Prometheus exporter | `nginx_ingress_*` (names `TO VERIFY`) | Same dashboard, top row |
| Compute (R47) | node-exporter, kube-state-metrics, cAdvisor (bundled in kube-prometheus-stack 95.0.0) | Standard | Bundled dashboards "Node Exporter / Nodes" and "Kubernetes / Compute Resources / Namespace (Pods)", plus `edai-compute` (planned) with CPU, RAM, disk, network per namespace `mcp`, `agents`, `llm`, `data` |
| GPU (`OPTIONAL`) | NVIDIA DCGM exporter (deployment on GKE `TO VERIFY`) | `DCGM_FI_DEV_GPU_UTIL`, `DCGM_FI_DEV_FB_USED` | `edai-compute`, GPU row |

**Scrape configuration:**
- ServiceMonitor/PodMonitor per Helm chart. `helm/llm-server` already has the guarded PodMonitor pattern, which the new charts reuse.
- Discovery label `release: kube-prometheus-stack`, `TO VERIFY` against the chart's default selector.

### 2. Logs (R48)

- **Collection:** Fluent Bit DaemonSet → Elasticsearch (ECK).
  - Index `logs-k8s-*`, enriched with Kubernetes metadata (namespace, pod, container, labels).
  - Retention: ILM deletes after 7 days (`estimate`; sized to the 30 Gi PVC in 04).
- **Service logs:** in-house services log one JSON object per line with `ts`, `level`, `service`, `msg`, `trace_id`, `span_id`, `customer_id` where relevant, and never prompt text or PII.
  - Implementation: the standard `logging` module plus a JSON formatter that reads the current OTel span. No new logging framework.
- **Kibana:**
  - Data view `logs-k8s-*`.
  - Saved searches "errors by service" and "by trace_id".
  - A small dashboard (log volume by namespace, error count by service).

### 3. Traces (R49)

| Hop | Instrumentation | Status |
|---|---|---|
| NGINX | NIC OpenTelemetry module | `TO VERIFY` (fallback: trace starts at the service) |
| agentgateway | Built-in tracing, already configured in `infra/k8s/llm/agentgateway.yaml` (policy `llm-frontend` → `otel-collector`) | Configured, unverified |
| MCP servers | `opentelemetry-instrumentation-fastapi` + `-httpx`; manual span per tool call with attribute `mcp.tool` | Planned |
| kagent / Substrate actors | kagent tracing settings | `TO VERIFY` (T03) |
| vLLM | `--otlp-traces-endpoint` | `TO VERIFY` for v0.34.0 |

- **Propagation:** W3C `traceparent` end to end.
- **OTel Collector pipelines:**
  - traces: receive OTLP, batch, export to Jaeger;
  - span metrics (`spanmetrics` connector, `TO VERIFY`): exported to Prometheus, and used for R51 (below).
- **Jaeger storage:** Elasticsearch, shared with logs, separate indices.

### 4. LLM telemetry (R50)

The existing dashboard `infra/k8s/llm/llm-telemetry-dashboard.json` (uid `edai-llm`) is reused.
Moving the model server to llm-d (T28) changes only the vLLM row's scrape target, not the queries.

| Rubric metric | Panel | Query source (`TO VERIFY` live in T32) |
|---|---|---|
| Input / output / total tokens per request | "Avg tokens per request (input/output/total) by client" | `agentgateway_gen_ai_client_token_usage_sum` / `_count`, label `gen_ai_token_type`, total series added |
| Total round-trip time per generation | "Request duration p95 through gateway" | `agentgateway_gen_ai_server_request_duration_bucket` |
| TTFT | "TTFT p95 through gateway" | `agentgateway_gen_ai_server_time_to_first_token_bucket` |
| PII-catch frequency | "PII-blocked prompt rate (451) and guardrail checks/s" | `agentgateway_requests_total{status="451"}` (451 is reserved for the PII guard), `agentgateway_guardrail_checks_total` |
| Context (not required) | vLLM row: KV cache, running/waiting, prefix cache hit rate, tokens/s | `vllm:kv_cache_usage_perc`, `vllm:num_requests_running`, `vllm:num_requests_waiting`, `vllm:prefix_cache_hits_total` / `_queries_total`, `vllm:generation_tokens_total`, `vllm:prompt_tokens_total` |

- **Per-client attribution:** the `client` label added by the `llm-frontend` policy.
- **Risk** (15): agentgateway and llm-d metric names are taken from documentation and the CRD schema, not yet from a live `/metrics` scrape.
  T32 compares every query with the live output and fixes the JSON if needed.

### 5. Agent telemetry (R51)

The source of truth is the in-house MCP servers, whose metric names we control. agentgateway and span metrics cross-check them.

| Rubric metric | Primary source | Cross-check |
|---|---|---|
| Calls to each MCP tool | `edai_mcp_tool_calls_total{server,tool,caller}`, a counter incremented in the shared tool wrapper; `caller` comes from the agent identity header set by agentgateway | `agentgateway_mcp_requests_total{server,resource,method="tools/call",outcome}` (documented, T03) |
| Failures per tool call | Same counter with `status="error"`, plus `edai_mcp_tool_errors_total{tool,error_type}` (`validation`, `upstream_timeout`, `upstream_5xx`, `not_found`, `fallback_used`) | Span status `ERROR` on `mcp.tool` spans |
| Calls to each agent | Agent-to-agent calls: A2A route metrics at agentgateway, labelled by backend (agent). UI- and coordinator-originated sessions: span metrics `calls_total{service_name, span_name}` from the OTel Collector | kagent / Substrate metrics, if exposed (`TO VERIFY`) |
| Latency per tool (`OPTIONAL`) | `edai_mcp_tool_duration_seconds{tool}` histogram | Jaeger span duration |

Dashboard `edai-agents` (planned):
- calls/s per agent;
- calls/s per tool (stacked by caller agent);
- error ratio per tool;
- top error types;
- tool p95 (`OPTIONAL`);
- KEDA replica count of the WorkerPools;
- the A/B row (§7).

### 6. A/B testing of LLM versions (R53)

Already designed and drafted (Part B); this plan keeps it, with the model server now behind llm-d.

1. **Variants:** two LoRA adapters of the same base model.
   - `edai-sql-v1`: rank 8, 1 epoch.
   - `edai-sql-v2`: rank 16, 3 epochs.
   - Both are loaded by vLLM with `--enable-lora --lora-modules`.
2. **Split:** clients call the virtual model `edai-sql`. The agentgateway `weighted` route sends traffic to `edai-sql-v1` / `edai-sql-v2` (50/50).
   - Variant models are `Internal`, so clients cannot choose an arm.
   - Changing the weights is a Git change, applied by `kubectl apply`.
3. **Online metrics:** the dashboard "A/B: request/s by served version" plus the token, TTFT and latency panels, split by the `gen_ai_response_model` label.
4. **Offline quality:**
   - Job `llm-ab-eval` (`llm/ab_eval.py`) sends the held-out SQL question set through the gateway to each arm.
   - It runs each generated SQL statement on the read-only warehouse and compares the rows with the gold answer.
   - It pushes `edai_llm_ab_accuracy`, `edai_llm_ab_sql_error_rate` and `edai_llm_ab_latency_p95_seconds` (label `variant`) to the PushGateway.
5. **Decision rule (`ASSUMPTION`):** promote v2 if its accuracy is at least 2 percentage points above v1 with no higher error rate. Shift weights 50/50 → 90/10 → 100/0.

### 7. A/B testing of agents with different model configs (R52)

`ARCHITECTURE DECISION`: the arms differ **only** in ModelConfig, so the effect of the model configuration is measured in isolation.

| Arm | Agent CR | ModelConfig | Difference (`ASSUMPTION`, final choice in T62) |
|---|---|---|---|
| A (control) | `data-agent-a` | `edai-default` (existing, model `edai-chat`, temperature 0.2) | — |
| B (candidate) | `data-agent-b` | `edai-variant-b` (planned) | Same base model with temperature 0.0 and maxTokens 512, **or** the model alias pointed at a different LLM version from §6; one variable per experiment |

1. **Deploy:** both Agent CRs use the same Harness, WorkerPool, tools and Langfuse prompt.
2. **Split:** the coordinator calls the data agent through the agentgateway A2A route. That route has `weighted` backendRefs to the two A2A backends (default 50/50).
   - Weighted A2A backends in AgentgatewayBackend / HTTPRoute are `TO VERIFY` (T03).
   - Fallback: two named routes, with the split done by the eval Job.
3. **Online metrics:** calls/s, error ratio and latency per arm from the A2A route metrics and span metrics (label `agent`).
   - LLM tokens per arm come from the `client` label: each arm has its own gateway key.
4. **Offline quality:** Job `agent-ab-eval` (planned, structure copied from `llm/ab_eval.py`).
   - Sends a golden set of 30 questions (`ASSUMPTION`) with expected tool and expected facts.
   - Scores per arm: tool-choice accuracy, answer correctness (exact facts), failure rate, p95 latency.
   - Pushes `edai_agent_ab_*{variant}` to the PushGateway.
5. **Dashboard:** row "Agent A/B" in `edai-agents`: traffic split, error ratio, p95, tokens/request, quality bargauges.
6. **Decision rule:** same as §6. Losing arms are scaled to 0, not deleted, so the experiment can be re-run.

## Dependencies

- kube-prometheus-stack and PushGateway (installed by `infra/helm/install.sh`, unverified on GKE).
- ECK, Fluent Bit, OTel Collector, Jaeger (T09, T10).
- NGINX routes R37–R39 (08).
- agentgateway (LLM, MCP and A2A routes).
- MCP servers (P6) and agents (P7).
- The LLM eval set (exists in `llm/`).

## Implementation tasks

| Task | Content |
|---|---|
| T09 | ECK, Kibana, Fluent Bit, Kibana route |
| T10 | OTel Collector, Jaeger, Jaeger route |
| T32 | Verify LLM telemetry names live, fix the dashboard |
| T33 | Run the LLM A/B |
| T58 | Web API metrics and dashboard |
| T59 | Compute dashboards |
| T60 | Trace and log correlation |
| T61 | Agent telemetry |
| T62 | Agent A/B |

## Technology choices

| Need | Choice | Why |
|---|---|---|
| Metrics | Prometheus + Grafana (kube-prometheus-stack) | Rubric example, already in the install script |
| Logs | Fluent Bit → Elasticsearch → Kibana | Rubric example (Kibana); Elasticsearch is also Jaeger's storage |
| Traces | OpenTelemetry → Jaeger | Rubric example; agentgateway emits OTLP natively |
| Batch eval results | PushGateway | Jobs are short-lived; already used by `llm/ab_eval.py` |
| FastAPI metrics | `prometheus-fastapi-instrumentator` | Standard middleware, a one-line setup |

## Configuration requirements

- Every chart ships a ServiceMonitor/PodMonitor, guarded by API capability like `helm/llm-server`.
- Every Grafana dashboard is a JSON file in Git, loaded as a ConfigMap with label `grafana_dashboard: "1"` (as in install.sh).
- `OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector.tracing:4317` for in-house services.
- Each agent arm and each eval Job has its own gateway API key (Vault `edai/llm-api-keys`, `edai/mcp-clients`).

## Testing

| Test | Type |
|---|---|
| Dashboard JSON validity: an existing test covers `edai-llm`; the same test is extended to new dashboards | Unit |
| Tool wrapper increments `edai_mcp_tool_calls_total` / `_errors_total` with the right labels, using `prometheus_client` `REGISTRY.get_sample_value` | Unit (R28 suite) |
| JSON log formatter includes `trace_id` when a span is active | Unit |
| End-to-end: one agent question produces one trace with gateway → agent → MCP → Feast/KServe spans, and its `trace_id` finds the matching logs in Kibana | Integration (T60) |
| Negative PII prompt increments the 451 panel | Integration (T32) |

## Acceptance criteria

| Row | Criterion |
|---|---|
| R46 | The Web API dashboard shows req/s, count and failures during the Locust run |
| R47 | Compute panels for CPU, RAM, disk and network are populated for all namespaces |
| R48 | Kibana shows logs from every namespace, searchable by `trace_id` |
| R49 | Jaeger shows a multi-service trace for an agent question |
| R50 | All four rubric metrics have a populated panel |
| R51 | Calls per agent, calls per tool and failures per tool are populated after the scripted conversations |
| R52 | Two agent arms receive traffic; the dashboard compares them; the eval results are pushed |
| R53 | Both LoRA arms receive traffic; the eval results are pushed; a decision is recorded |

## Expected evidence

- Screenshots: `edai-web-api` (with the Locust run), the compute dashboards, the Kibana search by `trace_id`, the Jaeger trace, `edai-llm` (every panel), `edai-agents`, both A/B rows.
- The A/B eval Job logs with the summary table.
- Links to the dashboard JSON files.
- These go into `docs/edai2/observability.md` and `docs/edai2/ab-testing.md` (planned).
