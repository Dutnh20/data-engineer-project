# 15 — Risk and Dependency Register

## Scales

- **Likelihood:** L (unlikely), M (plausible), H (expected without action).
- **Impact:**
  - L: cosmetic, or under 1 rubric point;
  - M: 1–4 points or about a week of rework;
  - H: more than 4 points, or a whole phase blocked.
- Likelihood and impact are judgements made at planning time (`estimate`). They are re-rated after the T03 checks and the T27/T44 spikes.

## Risk register

| ID | Area | Risk | L | I | Affected rows / tasks | Early check | Mitigation | Fallback |
|---|---|---|---|---|---|---|---|---|
| K-01 | Kubernetes / kagent | kagent 1.x needs Kubernetes ≥ 1.37 (confirmed in T03: Agent Substrate uses the `PodCertificateRequest` and `ClusterTrustBundle` APIs; kagent CI tests 1.35), which the GKE channel may not offer yet; 1.x is also a young release line | M | H | R19–R27, R40, P7 | T01: `gcloud container get-server-config`; T44 spike | Use the RAPID channel or pin a version | kagent 0.10.x (`kagent.dev/v1alpha2`) without Substrate. R27 (warm-up) would then need a different mechanism; this resolves K-02 |
| K-02 | Agent registry | agentregistry supports kagent 0.10.x only ("kagent v1.0.0 and newer are incompatible"; still true for agentregistry 0.5.0, T03) | H | M | R08, R21, R26, R41 | Read the release notes in T03 | Registry used as **catalog only** (`arctl apply`, UI), per the user decision of 2026-12-11; agents are deployed by Jenkins | If `arctl apply` of a kagent 1.x manifest fails validation, publish generic A2A/MCP entries (`spec.source.image` of the MCP servers; agent cards) |
| K-03 | A2A | Confirmed in T03: kagent 1.x Agent tools offer `mcp` and `subAgent` only, with no tool for calling a remote A2A agent; agents are reachable over A2A at the kagent controller (port 8083, no auth by default) | H | M | R24, R25, T47 | T03: read the kagent 1.x A2A docs; T44 spike | In-house `a2a-delegate` MCP tool that sends A2A `message/send` to the agentgateway A2A route is now the primary design (07) | If a newer kagent adds a remote A2A tool, switch to it and drop `a2a-delegate` |
| K-04 | Feast offline store | Parquet on MinIO through an S3 endpoint override. T03: the Feast 0.69.0 Dask offline store uses `s3_endpoint_override` for reads and `offline_write_batch`; a live test is still needed | L | M | R11, R12, R13, T17, T24 | T17 local test against the Compose MinIO | `offline_store: type: dask` with `FileSource(s3_endpoint_override=...)` | DuckDB offline store (also supports `offline_write_batch`). Not the PostgreSQL offline store: it lacks `offline_write_batch`, which breaks R12 |
| K-05 | Vector retrieval | Feast vector search with the PostgreSQL online store (pgvector) may be experimental or limited (index type, distance metric, top-k API) | M | M | R09, R22, T17, T18, T37 | T03: the Postgres online store implements `retrieve_online_documents_v2` in 0.69.0, but vector search is labelled alpha; local spike with 1 000 chunks in T17 | Keep embedding dimension small (384); cosine with normalised vectors | `rag-mcp` queries pgvector directly with SQL on the Feast-materialised table; Feast stays the write path and the registry |
| K-06 | Feast online availability | Online store latency or outage breaks every agent tool | M | M | R16–R18, R22, R32 | Locust p95 on `feature-mcp` | CNPG with 1 instance + backups; connection pooling; tool timeouts | Last-known-good cache in `feature-mcp` (08); a second CNPG instance if the budget allows |
| K-07 | Autoscaling | KEDA may not be able to drive a Substrate WorkerPool, even with the `/scale` subresource, or no per-agent metric exists | L | M | R19, R25, T48 | T03: kagent docs confirm the WorkerPool `/scale` subresource and HPA use; T48 spike for KEDA | Prometheus trigger on gateway request rate | HPA on the WorkerPool; or KEDA on a Deployment that fronts the agent (07) |
| K-08 | GPU quota | 2 × L4 quota in `asia-southeast1` not approved, or approved late | M | H | R03–R06, R50, R53 | T01 on day 1 | Request early; justify as coursework | Another region with L4 capacity (changes `infra/terraform` region vars); the llm-d CPU variant for functional evidence |
| K-09 | GPU cost | L4 nodes left running burn the budget (2 × g2-standard-8 for the benchmark) | M | M | Budget | Budget alerts (`budget` module) | GPU pool min 0; scale vLLM to 0 between sessions; second node only for T31 | Shorter benchmark matrix |
| K-10 | LLM resources | Qwen3-4B + LoRA + KV cache on a 24 GB L4: OOM or a short context under concurrency 64 | L | M | R04, R06 | T27: watch `vllm:kv_cache_usage_perc` | `--max-model-len` and `--gpu-memory-utilization` tuned; `max-loras` 2 | Lower the maximum concurrency in the benchmark; document the limit |
| K-11 | llm-d defaults | Quickstart defaults target 2 × Qwen3-32B (confirmed in T03: the llm-d v1.1.0 overlay requests `nvidia.com/gpu: 2`); the overlay must be cut down to a single L4 | H | M | R03, T27 | T27 spike | Own kustomize overlay with 1 GPU per pod and the 4B model | Keep the router; deploy vLLM with the existing `helm/llm-server` chart behind the InferencePool |
| K-12 | Agent tool-use quality | A 4B model may pick tools badly or produce malformed tool calls | M | H | R16–R25, R52 | Golden conversations in T45 | The llm-d v1.1.0 overlay already sets `--enable-auto-tool-choice --tool-call-parser=hermes` (T03); strict tool schemas; short prompts in Langfuse | A larger model that still fits one L4 (e.g. an 8B instruct model, `TO VERIFY` memory); fewer tools per agent |
| K-13 | agentgateway | Weighted split between A2A backends and retry fields are not documented (T03); metric names are documented but not yet observed live | M | M | R05, R23, R24, R50–R52 | T03 CRD inspection (done for core fields); T32 live scrape | Rely on in-house metrics where possible (10) | Split A/B in the eval Job instead of at the gateway; span metrics for agent call counts |
| K-14 | MCP compatibility | Protocol version mismatch between kagent `RemoteMCPServer` (streamable HTTP), agentgateway MCP federation and the Python MCP SDK | M | M | R18, R23 | T43: `tools/list` through the full path | Pin SDK versions in T03; one integration test per hop | SSE protocol if streamable HTTP fails; `failureMode: FailOpen` keeps the other servers' tools |
| K-15 | Sandbox | The rubric's agent-sandbox tutorial link returns 404; gVisor (GKE Sandbox) may restrict agent runtime syscalls | M | L | R20 | T44 | Substrate sandboxing docs; GKE Sandbox node pool already in Terraform | `sandboxClass` microvm if offered; else document the gVisor runtime class as the sandbox |
| K-16 | KFP / KServe | KFP standalone and KServe are heavy; KServe without Knative/Istio (RawDeployment) has fewer features | M | M | R13, R15 | T23 / T26 install on the `platform` pool | RawDeployment; model-inside-image means no storage initializer | KFP on a local kind cluster for R13 evidence only (`NEEDS CLARIFICATION` if acceptable) |
| K-17 | Service mesh | No mesh means no automatic mTLS between pods | L | L | Not a rubric item | — | NetworkPolicy default-deny + gateway auth + per-service credentials (08) | Add a mesh later as `OPTIONAL IMPROVEMENT` |
| K-18 | CI/CD secrets | Secrets leak through Jenkins logs, images or Git | L | H | R33–R36, R54 | Grep for secrets in CI (`gitleaks`, `TO VERIFY`) | Vault plugin with masked variables; no secrets in Jenkinsfiles; `.env` and `.claude/settings.local.json` never committed | Rotate the affected Vault paths |
| K-19 | Network | Private nodes pull from public registries (Docker Hub, GHCR, Hugging Face) through Cloud NAT; rate limits or slow pulls | M | M | All | First installs in T07 | Mirror heavy images to Artifact Registry; model cache PVC | Pre-pull with a DaemonSet; HF download once to MinIO |
| K-20 | Network (webhooks) | The VM has no public IP, so GitHub webhooks cannot reach Jenkins | H | L | R33–R36 | — | SCM polling (09) | Webhook path through NGINX to the VM (`OPTIONAL`) |
| K-21 | Storage | PD quota or PVC sizing too small (Elasticsearch, Prometheus, model cache) | M | M | R38, R47–R49 | `kubectl get pvc`, disk alerts | `Retain` StorageClass; ILM retention; 7-day Prometheus retention | Expand PVCs (`allowVolumeExpansion`, `TO VERIFY` on the StorageClass) |
| K-22 | Platform capacity | DataHub + Elasticsearch + KFP + Airflow exceed the `platform` pool (2–3 × e2-standard-8) | M | M | R10, R13, R38 | Requests vs allocatable after P2 | Sized-down values; one Elasticsearch shared by logs and Jaeger; DataHub only during governance demos | Scale the pool to 4 nodes for the demo window |
| K-23 | Embedding model | Vietnamese quality or licence of `intfloat/multilingual-e5-small` not acceptable | L | M | R09, R22, R56 | T03 licence check; Ragas context recall in T63 | Golden set measures retrieval quality | Another multilingual model of the same size (`TO VERIFY`) |
| K-24 | PII guard false positives | The PII guard blocks agent prompts that contain RAG context or synthetic contact data | M | M | R05, R22, R50 | Golden conversations; 451 rate panel | The corpus generator avoids real-looking phone/email formats (05) | Adjust the guard patterns per route; exempt RAG context fields if supported |
| K-25 | Metric names | Third-party metric names (agentgateway, llm-d, NGINX, kagent) are taken from docs, not live scrapes | M | L | R46, R50, R51 | T32 / T58 / T61 | T03: the agentgateway docs list the same names the `edai-llm` dashboard uses; verify against live `/metrics` before taking screenshots | Recording rules that rename to stable names |
| K-26 | Effort | 76.5 person-days (`estimate`) may exceed the time left | M | H | All | Milestone burn-down | Points-first ordering (13); cheap points early (R37, R42, R44, R45) | Cut `OPTIONAL` items first, then N2 (keep N1) |
| K-27 | Uncommitted work | Parts A/B and this plan are uncommitted on a feature branch | M | M | All | `git status` | T02 commits on day 1 | — |
| K-28 | Rubric source | The prompt names `EDAI K11 - DE(4).xlsx`, which was not found; the plan uses `EDAI K11 - DE.xlsx` | L | M | All | User confirmation | `NEEDS CLARIFICATION` in 01 | Re-run the requirement extraction on the correct file and diff the rows |
| K-29 | Airflow version | GKE uses Airflow 3.2.2 (chart 1.22.0 default) while the EDAI-1 DAGs were written for Airflow 2.10.5 (found in T03) | M | M | R09, R11, T14, T18, T19 | `tests_airflow/test_dags.py` against an Airflow 3 image | Follow the Airflow 2 → 3 upgrade guide; new DAGs are written for Airflow 3 from the start | Run the chart with an Airflow 2.10.5 image if the chart still supports it (`TO VERIFY`) |

## Top 5 risks

| Rank | Risk | Why it ranks high |
|---|---|---|
| 1 | K-01 kagent 1.x on GKE (K8s ≥ 1.37) | Blocks P7, the largest block of points (26 in M6) |
| 2 | K-08 L4 quota | Blocks the whole LLM lane, which the agents need |
| 3 | K-12 4B model tool-use quality | Agents may "work" but fail their conversations, which undermines R16–R25 and R52 |
| 4 | K-03 A2A delegation gap | R24/R25 depend on it; the fallback is in-house code |
| 5 | K-05 Feast vector search (alpha) | On the critical path to every RAG tool; K-04 was lowered after T03 |

## External dependency register

T03 (2026-12-11) pinned the versions still marked `TO VERIFY` below; see [docs/edai2/infrastructure.md](../edai2/infrastructure.md) §1.

| Dependency | Used for | Version state | Owner of the check |
|---|---|---|---|
| GCP project, billing, quotas | Everything | `NEEDS CLARIFICATION` | T01 |
| Domain + Let's Encrypt | R37–R43 | `NEEDS CLARIFICATION` (domain) | T01, T08 |
| GKE Kubernetes version | kagent 1.x | ≥ 1.37 required (confirmed); channel availability open | T01 |
| llm-d v1.1.0 + GAIE CRDs v1.6.2 | R03 | `verified` (T03) | T27 |
| vLLM `v0.34.0` (tested by llm-d v1.1.0) | R03–R06 | `verified` image tag | — |
| Qwen3-4B-Instruct-2507 (Hugging Face) | Base model | Used in Part B design; download path through NAT | T27 |
| agentgateway v1.8.1 | R05, R23, R24 | `verified` | — |
| kagent CRDs 1.0.1 / controller | R07, R16–R27 | CRDs `verified`; controller `TO VERIFY` | T03, T44 |
| agentregistry chart, `arctl` | R08, R21, R26, R41 | `TO VERIFY` | T03, T50 |
| Feast | R09–R12 | `TO VERIFY` | T03, T17 |
| KFP, MLflow, KServe | R13–R15 | `TO VERIFY` | T03 |
| Langfuse v3 | R34, R35 | `verified` image tag | — |
| Jenkins LTS + Vault plugin | R33–R36, R54 | Image `verified`; plugin `TO VERIFY` | T52 |
| KEDA, ECK, Fluent Bit, OTel Collector, Jaeger, CNPG, Strimzi, Airflow chart, DataHub chart | Platform | `TO VERIFY` | T03 |
| Ragas, Chaos Mesh, mutmut, Hypothesis, hypothesis-crosshair, Locust | Testing / novel | `TO VERIFY` | T03 |
| Embedding model `intfloat/multilingual-e5-small` | RAG | Licence and version `TO VERIFY` | T03 |

## Internal dependencies (summary)

The full graph is in 13. The joins that carry the most risk:

| Join | Dependencies | Risks involved |
|---|---|---|
| Agents | LLM gateway (T29) + MCP gateway (T43) + kagent (T44) | K-01, K-11, K-14 |
| MCP tools | Feast online (T17) + KServe (T26) | K-04, K-05, K-16 |
| CI/CD for agents | Langfuse on the VM (T05) + Jenkins Vault (T52) + registry (T50) | K-02, K-18 |
