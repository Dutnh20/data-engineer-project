# 11 — Novel Ideas Plan

## Objective

`RUBRIC REQUIREMENT`:

| Row | Requirement | Points |
|---|---|---|
| R56 | Novel idea 1 | 2 |
| R57 | Novel idea 2 | 2 |

The rubric gives no further definition. Selection criteria (`ASSUMPTION`):
- not already covered by another rubric row;
- solves a real weakness of this platform;
- produces a **measurable** before/after result;
- can be demonstrated live and proved with committed evidence.

EDAI-1 already used Apache Iceberg for Gold and dbt on the warehouse as its novel ideas (commit `8abdba3`). The ideas below are new for EDAI-2.

| Idea | Status | Weakness it addresses |
|---|---|---|
| **N1. RAG quality gate in CI with Ragas** | Selected for R56 | Nothing in the rubric measures whether the RAG answers are correct. A chunking or embedding change could silently make the agents worse, and CI would still be green |
| **N2. Chaos engineering with Chaos Mesh** | Selected for R57 | R18 asks for rolling update and **automatic fallback**, and R32 asks for an SLA. Neither is proved under failure; N2 measures them |
| A1. Cost per request with OpenCost | Alternative | Cost visibility for the L4 node and the agents |
| A2. Policy-as-code with Kyverno | Alternative | Admission rules: signed images only, no `latest` tags, required probes and limits |

## Architecture

```mermaid
flowchart LR
    subgraph N1["N1 · RAG quality gate"]
        GS["Golden Q&A set<br/>(generated with the corpus)"]
        RE["ragas-eval Job"]
        RM["rag-mcp"]
        LLM["agentgateway → llm-d"]
        PG1["PushGateway"]
        JK["Jenkins RAG pipeline"]
        GS -->|"1. questions + reference answers"| RE
        RE -->|"2. retrieve contexts"| RM
        RE -->|"3. generate answer + judge"| LLM
        RE -->|"4. scores"| PG1
        RE -->|"5. pass / fail"| JK
    end
    subgraph N2["N2 · Chaos experiments"]
        CM["Chaos Mesh controller"]
        TGT["Targets: feature-mcp, rag-mcp,<br/>ml-mcp, KServe predictor"]
        LC["Locust (steady load)"]
        PR["Prometheus"]
        CM -->|"6. pod-kill / network delay / HTTP abort"| TGT
        LC -->|"7. load during experiment"| TGT
        TGT -->|"8. error rate, p95, fallback count"| PR
    end
```

## Components

### N1 — RAG quality gate with Ragas (R56)

1. **Golden set:**
   - The synthetic corpus generator (05, T16) also writes about 50 question / reference-answer / source-chunk triples (`estimate`).
   - The questions come from the same templates as the documents, so their facts are known exactly.
   - The set is versioned with the corpus (`corpus_version`).
2. **Evaluation Job `ragas-eval`** (planned, `pipelines/rag/eval/`):
   - For each question: call `rag_search_chunks` on `rag-mcp`, then generate an answer through agentgateway (`edai-chat`).
   - Compute Ragas metrics: faithfulness, answer relevancy, context precision, context recall.
   - Judge LLM: the same self-hosted model through the gateway (`ASSUMPTION`). No external API is needed, so no data leaves the cluster.
   - Ragas version and the Ragas metric API are `TO VERIFY`.
3. **CI gate:** in the R33 pipeline, after the smoke check:
   - fail if context recall or faithfulness drops more than 0.05 below the stored baseline (`ASSUMPTION`, thresholds tuned on the first run);
   - on failure, the RAG DAG image tag is rolled back.
4. **Dashboard:** row "RAG quality" in `edai-agents`, with one series per `corpus_version` / chunking config.
5. **Measurable result:** a before/after table for two chunking configs, for example 256/32 tokens versus 512/64, showing that the gate picks the better one.
   A deliberately bad config (chunk size 64 tokens) must be blocked by the gate.

### N2 — Resilience experiments with Chaos Mesh (R57)

1. **Install:** Chaos Mesh chart (`TO VERIFY` version). The controller is limited to the namespaces `mcp` and `kserve-models` (`ARCHITECTURE DECISION`), never `data` or `vault`.
2. **Experiments** (declared as CRs in `chaos/` (planned), run one at a time while Locust applies a steady load of 20 users):

   | ID | Fault | Target | Hypothesis (pass condition) |
   |---|---|---|---|
   | E1 | PodChaos pod-kill, 1 pod every 30 s for 5 min | `feature-mcp` | Error rate < 1%, p95 within the SLA in 09, because of ≥2 replicas, readiness probes and NGINX retry |
   | E2 | NetworkChaos delay 2 s | `feature-mcp` → Feast online store | `feature_get_user_features` answers from the last-known-good cache with `stale: true` within the tool timeout, instead of failing (R18 application layer in 08); `edai_mcp_tool_errors_total{error_type="fallback_used"}` rises |
   | E3 | HTTPChaos abort 50% | KServe predictor (2 replicas) | Gateway/client retry keeps user-facing errors < 1%; calls that still fail return the typed `MODEL_UNAVAILABLE` error within the timeout, and the agent says the prediction is unavailable rather than inventing one |
   | E4 | Rolling update during load (no Chaos CR; `helm upgrade` with a new tag) | `feature-mcp` | Zero failed requests (`maxUnavailable: 0`) |

3. **Measurable result:** a table per experiment with error rate, p95 and fallback count, taken from Prometheus for the experiment window.
   Each experiment is run twice:
   - **without** the protection (1 replica; cache fallback disabled by a feature flag);
   - **with** it.

   The difference is the result.

### Alternatives (kept in reserve)

| Idea | Measurable result | Why it is not first choice |
|---|---|---|
| A1. OpenCost | Cost per namespace per hour, and cost per 1 000 LLM requests | Mostly reporting; lower engineering depth |
| A2. Kyverno | Admission blocks a non-compliant manifest (no limits, `latest` tag); a policy report | Valuable, but partly overlaps the R44/R45 hardening work |

## Dependencies

| Idea | Depends on |
|---|---|
| N1 | Corpus generator (T16), `rag-mcp` (T37), LLM path (T29), Jenkins RAG pipeline (T53) |
| N2 | MCP servers with fallback (T36–T39), Locust (T41), Prometheus |

## Implementation tasks

| Task | Content |
|---|---|
| T63 | Ragas gate |
| T64 | Chaos Mesh experiments |

Both are in phase P10, so they start only after the rubric core is working.

## Technology choices

| Need | Choice | Why |
|---|---|---|
| RAG evaluation | Ragas | Standard RAG metrics; works with any OpenAI-compatible judge |
| Fault injection | Chaos Mesh | Kubernetes-native CRs (pod, network and HTTP faults) with a UI; namespace-scoped |

## Configuration requirements

- `ragas-eval` uses its own gateway API key: client `ragas`, added to Vault `edai/llm-api-keys`.
- Chaos Mesh: namespace filter for `mcp` and `kserve-models`; the dashboard UI uses `kubectl port-forward` only.
- A feature flag `FALLBACK_ENABLED` (default `true`) in `feature-mcp`, used only for the "without protection" runs.

## Testing

| Test | Type |
|---|---|
| Golden-set generator determinism: same seed gives the same questions | Unit |
| The gate script compares scores with the baseline correctly; boundary at exactly −0.05 | Unit (EP/BVA style) |
| Each chaos experiment has a written hypothesis and a pass/fail check query | Manual run with recorded results |

## Acceptance criteria

| Row | Criterion |
|---|---|
| R56 | A CI run where a bad chunking config is **blocked** by the Ragas gate, plus a run where a good config passes; a score table per config |
| R57 | E1–E4 results with and without protection; all "with protection" runs meet their hypothesis, or the gap is documented |

## Expected evidence

- Jenkins log of the blocked and the passing RAG pipeline runs.
- Ragas score table and the Grafana "RAG quality" panel.
- Chaos Mesh experiment CRs, a Grafana screenshot for each experiment window, and the results table.
- These go into `docs/edai2/novel-ideas.md` (planned).
