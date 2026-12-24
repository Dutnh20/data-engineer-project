# 07 — Agent Platform Plan (kagent 1.x, Agent Substrate, registry, Langfuse)

## Objective

`RUBRIC REQUIREMENT`:

| Row | Requirement |
|---|---|
| R07 | Global model config used by all agents |
| R08 | Agent registry and its UI |
| R19 | Agent 1: multi-replica, KEDA autoscaling |
| R20 | Sandbox |
| R21 | Publish Agent 1 to the registry |
| R22 | Agent 2 with ML and RAG tools |
| R25 | Coordinator: multi-replica, KEDA autoscaling |
| R26 | Publish the coordinator |
| R27 | Warm-up / Agent Fleet via Agent Substrate |
| R34–R35 | System prompts from a prompt-management tool (Langfuse); the CI/CD itself is in 09 |
| R40 | UI to test agents |

**User decision (2026-12-11):**
- **kagent 1.x** on **Agent Substrate**.
- **agentregistry is a catalog only.** Artifacts are published with `arctl` and shown in its UI. Registry-driven deploy is not used, because it supports kagent v0.10.x only.

## Architecture

```text
kagent UI ──> kagent controller ──> Agent (api.kagent.dev/v1alpha3)
                                      ├─ harnessRef ─> Harness (substrate.workerPoolRef, snapshotPolicy → GCS)
                                      └─ template.inline: systemPromptFrom (ConfigMap rendered from Langfuse),
                                                          modelConfig → edai-default (agentgateway → llm-d),
                                                          tools.mcp → RemoteMCPServer (URL = agentgateway MCP route)
Substrate WorkerPool (pool "agents", gVisor) runs pre-started Workers; each user session is an Actor placed on a Worker.
Idle Actors are suspended to ActorSnapshots and resumed on any Worker with free capacity.
```

The agent sequence diagram is in 03 §6.

## Components

### 1. kagent 1.x and Agent Substrate (R20, R27)

- **Install:** kagent 1.x with Substrate, per the 1.x docs.
  - CRDs `kagent-crds` 1.0.1 (`verified`).
  - Controller chart `kagent` 1.0.1; Agent Substrate 1.0.0 from `oci://ghcr.io/kagent-dev/substrate/helm/` (`substrate-crds`, `substrate-podcert`, `substrate-atelet`, `substrate`, namespace `ate-system`). Confirmed in T03.
  - Prerequisites (T03): **Kubernetes ≥ 1.37** and a **PostgreSQL ≥ 15 with pgvector** that we provide (database `kagent` on the shared CloudNativePG cluster).
    Connection Secrets: `kagent-postgres-owner` / `-readwrite` and `substrate-postgres-owner` / `-readwrite`, `sslmode=verify-full`.
- **WorkerPools (`ARCHITECTURE DECISION`):**

  | WorkerPool | Runs | Workers |
  |---|---|---|
  | `wp-coordinator` | Coordinator | min 2 |
  | `wp-specialists` | Agent 1 and Agent 2 | min 2 |

  - Both pools are on node pool `agents` with sandbox class **gVisor** (default).
  - Two pools let the two tiers be scaled and measured independently (R19 vs R25).
  - Sharing one pool between Agent 1 and Agent 2 is itself the fleet demonstration (R27).
- **Harness:** one per WorkerPool, with `substrate.workerPoolRef`, and `snapshotPolicy.location` set to the GCS bucket from `infra/terraform/storage`.
- **Sandbox (R20):**
  - gVisor sandbox class on the WorkerPool.
  - Default-deny egress. `EgressPolicy` (`spec.destinations[].origin`) allows only the agentgateway proxy and Langfuse.
  - `EgressPolicy` also injects per-agent credentials (`authentication.header` + `secretKeyRef`, or `actorJwt`).
  - `NEEDS CLARIFICATION`: the rubric's agent-sandbox link (404) pointed at another project; the Substrate sandbox is used instead.
- **Warm-up / fleet (R27):** pre-started Workers (pool minimum above 0) plus Actor snapshots. Evidence:
  - cold start: pool scaled from 0, time to first token of a new session;
  - warm start: an Actor placed on a running Worker;
  - resume from a snapshot;
  - many concurrent sessions (Actors) on two Workers.

### 2. Global model config (R07)

`infra/k8s/llm/kagent-modelconfig.yaml` already exists (`ModelConfig edai-default`, provider `OpenAI`, model `edai-chat`,
`baseUrl` = agentgateway, API key from Vault).

- Every Agent uses `modelConfig: {name: edai-default, namespace: kagent}`.
- `allowedNamespaces` is limited to namespaces labelled `edai.dev/agents=true`.
- The only change: once llm-d replaces standalone vLLM, the gateway's backend URL moves. The ModelConfig itself does not change, which is the point of routing through the gateway.

### 3. MCP tools as seen by agents

| RemoteMCPServer | URL (agentgateway MCP route) | Protocol | Tools exposed to agents |
|---|---|---|---|
| `edai-mcp` | `http://agentgateway-proxy.agentgateway-system.svc.cluster.local/mcp` | `STREAMABLE_HTTP` | `feature_get_user_features`, `feature_get_chunk`, `rag_search_chunks`, `ml_predict_purchase` (prefixed per target by agentgateway federation) |

- `ARCHITECTURE DECISION`: one federated MCP endpoint at the gateway.
  - Per-agent tool authorization happens at the gateway, using CEL on the agent identity (08).
  - Each Agent also lists only the tools it needs (`tools.mcp.tools`), as defence in depth.
- **Identity:** `RemoteMCPServer.spec.actorJwt` (audience `agentgateway`) gives each actor a JWT that the gateway validates.
  If the gateway cannot validate Substrate actor JWTs (`TO VERIFY`), the fallback is a static per-agent API key from Vault (`edai/mcp-clients`).

### 4. The three agents

| Agent | Rubric | Responsibility | Tools | Talks to |
|---|---|---|---|---|
| **Agent 1 — Data/RAG agent** (`data-agent`) | R16–R21 | Answers questions that need customer data or store documents: customer profile and behaviour features; policy, FAQ and product facts | `feature_get_user_features`, `feature_get_chunk`, `rag_search_chunks` | MCP gateway, LLM gateway |
| **Agent 2 — ML + RAG agent** (`ml-rag-agent`) | R22 | Takes online features for a customer, predicts 7-day purchase propensity, and grounds recommendations in RAG documents (e.g. relevant return or warranty policy) | `feature_get_user_features` (online feature store), `ml_predict_purchase` (ML inference service), `rag_search_chunks` (RAG) | MCP gateway, LLM gateway |
| **Coordinator** (`coordinator`) | R25–R26 | Classifies the user request, delegates sub-tasks to Agent 1 and/or Agent 2, merges the results, answers | Delegation to Agent 1 and Agent 2 **through the A2A gateway** | A2A gateway, LLM gateway |

**T03 result:** kagent 1.x has no tool type for calling a remote A2A agent. Every agent is reachable over A2A at the kagent controller
(port 8083, `POST /agents/{namespace}/{name}`, header `A2A-Version: 1.0`, no authentication by default).
**Option 2 below (`a2a-delegate`) is therefore the chosen design**; the agentgateway A2A backend points at `kagent-controller:8083`,
and only agentgateway may reach that port (NetworkPolicy).

**Delegation mechanism (risk K-03, T47):** kagent 1.x `Agent.spec.template.inline.tools` offers `mcp` and `subAgent`.
`subAgent` references an AgentTemplate, which suggests in-runtime sub-agents rather than network A2A calls. R24 requires agent-to-agent
traffic to go through agentgateway. The plan, in order of preference:

1. **Native A2A.** If kagent 1.x exposes agents over A2A and can call remote A2A agents, the coordinator calls Agent 1 and Agent 2 at agentgateway A2A routes (`AgentgatewayBackend.spec.a2a`).
2. **Fallback: `a2a-delegate` MCP tool** (in-house, small).
   - The coordinator calls the MCP tool `delegate(agent, task)` through the MCP gateway.
   - The tool sends a proper A2A `message/send` to the agentgateway A2A route of the target agent.
   - Agent-to-agent traffic still enters through the A2A gateway, with its own authentication and policy.
   - The A2A endpoints of Agent 1 and Agent 2 are exposed only to agentgateway (NetworkPolicy).

`subAgent` is **not** used for Agent 1 and Agent 2, because it would bypass the A2A gateway.

### 5. Multi-replica and autoscaling (R19, R25)

- **Multi-replica:** each WorkerPool keeps at least 2 Workers. Actors of the same agent spread across Workers.
- **KEDA:** `ScaledObject` per WorkerPool, with `scaleTargetRef` = WorkerPool. T03: the kagent docs confirm the `/scale` subresource and HPA use; KEDA itself is tested in T48.
  - Trigger: Prometheus. Request rate per agent at the A2A/MCP gateway, or the Substrate active-actor gauge if exposed.
  - Limits: min 2, max 6 (`estimate`).
- **Fallback:** if KEDA cannot drive WorkerPool, KEDA drives the A2A-facing agent endpoint Deployment (if any), or an HPA on the WorkerPool.
  Recorded as risk K-07 in 15.
- **Scale test:** Locust or `hey` drives chat sessions through agentgateway A2A. Record Worker count over time, with screenshots of the Grafana panel and `kubectl get workerpool -w`.

### 6. Prompt management with Langfuse (R34, R35)

- **Prompts in Langfuse (VM):** `edai-coordinator`, `edai-data-agent`, `edai-ml-rag-agent`. Each has versions and the label `production`.
- **The Jenkins deploy stage:**
  1. Fetches the `production` version with the Langfuse API (keys from Vault `edai/langfuse`).
  2. Renders ConfigMap `agent-prompts` (one key per agent, annotation `langfuse/version: <n>`).
  3. Applies it with the Agent CR, which reads `systemPromptFrom: {name: agent-prompts, key: <agent>}`.
     Whether `systemPromptFrom` resolves a ConfigMap or a Secret is `TO VERIFY`.
- **Evidence:** the Langfuse version number equals the ConfigMap annotation on the deployed agent.

### 7. Agent registry: catalog (R08, R21, R26, R41)

- **Install:** agentregistry chart `oci://ghcr.io/agentregistry-dev/agentregistry/charts/agentregistry` in namespace `agentregistry`.
  - It uses the shared PostgreSQL (database `agentregistry`), because the bundled one is dev-only.
  - The UI is on port 12121, exposed as `registry.edai.<domain>` behind NGINX basic auth (R41).
- **Publishing from Jenkins:**
  - `arctl apply -f agent.yaml` with `apiVersion: ar.dev/v1alpha1`, `kind: Agent`: name, description, `mcpServers` references, and the `source.image` of the agent runtime or harness.
  - MCP server entries for `feature-mcp`, `rag-mcp`, `ml-mcp` (OCI images). The MCP publish manifest format is `TO VERIFY`.
- `ASSUMPTION`: a catalog entry that describes a kagent 1.x agent satisfies "publish for governance". The rubric's deliverable is the registry UI listing the agent.
- The registry `Deployment` / runtime feature is not used (incompatible with kagent 1.x).

### 8. UI to test agents (R40, R42)

The kagent UI is exposed as `agents.edai.<domain>` through NGINX with basic auth and a rate limit (`infra/k8s/ingress/policies.yaml`
pattern). Chat screenshots with each agent are the R19/R22/R25 deliverables.

## Dependencies

- LLM gateway and llm-d (P5).
- MCP servers and the MCP gateway (P6).
- PostgreSQL (database `kagent`, `agentregistry`).
- GCS snapshot bucket (Terraform `storage`).
- Langfuse and Vault on the VM.
- KEDA.
- Prometheus (scaling metrics).

## Implementation tasks

| Task | Content |
|---|---|
| T44 | kagent + Substrate |
| T45 | Agent 1 |
| T46 | Agent 2 |
| T47 | Coordinator + A2A |
| T48 | KEDA |
| T49 | Warm-up evidence |
| T50 | Registry |
| T51 | kagent UI ingress |
| T54–T55 | CI/CD prompt flow (09) |

## Technology choices

| Need | Choice | Why |
|---|---|---|
| Agent runtime | kagent 1.x + Agent Substrate | User decision; covers sandbox, warm-up and fleet natively |
| Registry | agentregistry (rubric tutorial), catalog mode | Compatibility constraint |
| Prompts | Langfuse v3 on the VM (Ansible role exists) | Rubric example |
| Autoscaling | KEDA (rubric tutorial) | — |

## Configuration requirements

- Agent manifests are kept under `agents/<agent>/agent.yaml` plus `registry.yaml` (planned). The prompt is not stored in Git; Langfuse is the source.
- Namespace `agents` keeps the label `edai.dev/agents=true` (already in `infra/k8s/base/namespaces.yaml`).
- Vault paths: `edai/kagent-db`, `edai/agentregistry-db`, `edai/mcp-clients`, `edai/langfuse`.

## Testing

| Test | Technique |
|---|---|
| Agent manifests validate with server-side dry-run against kagent 1.x CRDs | CI static check (same method already used in this branch) |
| Scripted conversations per agent (golden questions), checking tool calls in the trace (correct tool, no direct MCP or agent connection) | Integration |
| Egress denial: an agent asked to fetch an external URL fails and the denial is logged | Sandbox check |
| Scale test | Load |

## Acceptance criteria

| Row | Criterion |
|---|---|
| R19 / R25 | Two or more Workers serve the agent; under load KEDA raises the Worker count and lowers it after the cool-down (graph) |
| R20 | WorkerPool sandbox class = gVisor (YAML); a disallowed egress attempt is denied |
| R21 / R26 / R08 / R41 | Agents and MCP servers are visible in the registry UI at `registry.edai.<domain>` |
| R22 | One conversation shows `feature_get_user_features`, `ml_predict_purchase` and `rag_search_chunks` in the trace, and the answer cites the model version and document sources |
| R27 | Table of cold, warm and resume latency; N sessions served by M Workers (N ≫ M) |
| R34 / R35 | The deployed prompt version equals the Langfuse `production` version |

## Expected evidence

Screenshots and links for:
- kagent UI chats;
- `kubectl get agents,workerpools`;
- the registry UI;
- Grafana scale graph;
- the Substrate timing table;
- Langfuse prompt version, next to the ConfigMap annotation.

YAML links to `agents/` (planned). These go into `docs/edai2/agent-platform.md` (planned).
