# 08 — Gateway Architecture and Security Plan

## Objective

`RUBRIC REQUIREMENT`:

| Row | Requirement |
|---|---|
| R05 | agentgateway security and policy for the LLM |
| R18 | MCP deployment with rolling update and auto fallback |
| R20 | Sandbox |
| R23 | MCP gateway |
| R24 | A2A gateway |
| R37–R41 | UIs behind NGINX |
| R42 | Basic auth and rate limit |
| R43 | Domain and HTTPS for the Web API |
| R54 | Vault |

`NOT A RUBRIC ITEM`: service mesh. It is evaluated below and not recommended.

## Architecture

The security architecture diagram is in 03 §8, and the agent sequence in 03 §6. There are two layers of gateways:

- **NGINX Ingress Controller** (F5 NIC 2.9.2) is the **only external entrypoint**. It handles TLS termination, basic auth, API-key checks and per-IP rate limits for humans and external clients.
- **agentgateway** (v1.8.1) is the **only internal entrypoint for agent traffic**, in three roles on one Gateway `agentgateway-proxy`:
  - LLM gateway;
  - MCP gateway;
  - A2A gateway.

  Agents reach nothing else: their Substrate egress is default-deny with an `EgressPolicy` allow-list of agentgateway and Langfuse.

## Components: gateway matrix

| Gateway | Entrypoint for | Clients | Backends | Authentication | Authorization | Rate limiting | TLS | Config |
|---|---|---|---|---|---|---|---|---|
| NGINX (`grafana.`, `kibana.`, `jaeger.`, `agents.`, `registry.`) | Human UIs | Browsers | Grafana, Kibana, Jaeger, kagent UI, agentregistry UI | Basic auth (htpasswd from Vault `edai/ingress`) | Any authenticated operator | 10 r/s per IP, burst 20 → 429 | Let's Encrypt via cert-manager, HTTP→HTTPS redirect | `infra/k8s/ingress/` (Grafana and `llm.` exist; others planned) |
| NGINX (`api.`) | Web API (R43) | External programs, Locust | `feature-mcp` REST paths | API key (NIC `Policy.apiKey`, keys from Vault `edai/api-clients`) | Key ⇒ client | Per key / IP | Yes | Planned |
| NGINX (`llm.`) | LLM API for external testing | Developers, bench clients outside the cluster | agentgateway | Passed through to agentgateway | — | Per IP | Yes | Exists |
| agentgateway **LLM** | All LLM calls | Agents (ModelConfig), Jobs | llm-d router → vLLM | API key `Strict`, one key per client (Vault `edai/llm-api-keys`) | Model visibility: `edai-sql-v1/v2` are `Internal`, only reachable through the virtual model | 600 req/min and 300 000 tokens/min per client | In-cluster HTTP (`ASSUMPTION`: VPC-internal plain text is acceptable without a mesh) | `infra/k8s/llm/agentgateway.yaml` (exists) |
| agentgateway **MCP** | All tool calls (R23) | Agents (RemoteMCPServer) | `feature-mcp`, `rag-mcp`, `ml-mcp` (federated targets) | Actor JWT (`RemoteMCPServer.actorJwt`), or a per-agent API key as fallback | CEL per tool: Agent 1 may call `feature_*` and `rag_*`; Agent 2 may call `feature_get_user_features`, `ml_predict_purchase`, `rag_search_chunks`; the coordinator only `delegate` (if the fallback is used) | Per agent identity | As above | Planned (T43) |
| agentgateway **A2A** | Agent-to-agent calls (R24) | Coordinator | Agent 1, Agent 2 A2A endpoints | Actor JWT / per-agent key | CEL: only the identity `coordinator` may call `data-agent` and `ml-rag-agent`; specialists cannot call each other | Per caller | As above | Planned (T47) |
| llm-d router | Load- and prefix-aware routing to vLLM replicas | agentgateway only | vLLM pods | — (not a security boundary) | NetworkPolicy: ingress only from `agentgateway-system` and `monitoring` | — | — | Planned (T27–T29) |

### Why each policy (asked for by R05, R23, R24)

| Policy | Reason |
|---|---|
| Per-client keys / identities | Attribution in telemetry (R50, R51), revocation of a single agent, and the basis of authorization |
| Tool-level authorization | Least privilege. Agent 1 has no business calling the ML model; the coordinator has no direct data access. This limits damage from prompt injection |
| Token and request rate limits per client | A looping agent cannot starve the single GPU pool or the MCP servers |
| PII prompt guard (status 451) | Customer contact data never reaches the LLM. The distinct status code makes the R50 "PII frequency" metric exact |
| `Internal` model visibility | A/B arms cannot be selected by clients, which keeps the traffic split unbiased (R53) |
| Default-deny egress for agents | A compromised or prompt-injected agent cannot exfiltrate data or bypass the gateways |

## MCP server vs a regular Web API (R18)

| Aspect | Regular REST Web API | MCP server |
|---|---|---|
| Protocol | Resource URLs, HTTP verbs, one request per call | JSON-RPC 2.0 over streamable HTTP: `initialize` → `tools/list` → `tools/call`, optional server→client streaming |
| Contract | OpenAPI for developers | Self-describing tool schemas (name, description, JSON Schema) that the **LLM** reads to decide calls |
| State | Usually stateless | A session (`Mcp-Session-Id`); either sticky routing or explicit stateless mode |
| Deployment consequences | Standard rolling update | Long-lived streams must drain: `preStop` sleep plus `terminationGracePeriodSeconds` above the longest tool call. Readiness only after tools are registered. `maxUnavailable: 0`. The gateway's `sessionRouting` must match the server mode (`Stateless` chosen, so any replica can serve any call). New tool versions must stay backward compatible, because agents cache `tools/list` per session |
| Clients | Programs | Agents through the MCP gateway |

`ARCHITECTURE DECISION`: `feature-mcp` serves **both**. FastAPI routes give the REST Web API (R16, R32, R43), and an MCP endpoint `/mcp`
exposes the same functions as tools (R18). One codebase and one test suite; two contracts.

**How an agent calls a tool:**

1. The agent's LLM chooses a tool from `tools/list`, which comes from the federated MCP route on agentgateway.
2. The actor sends `tools/call` to agentgateway with its JWT or key.
3. agentgateway authenticates the caller, evaluates the CEL tool authorization and the rate limit, then forwards to the target MCP server Service.
4. The server validates the arguments with Pydantic, runs the async I/O (Feast, KServe), and returns a typed result or a typed error.
5. agentgateway records metrics and a span, then returns the result to the agent.

## Rolling update and auto fallback (R18)

Following the rubric's rolling-deployment reference:

| Layer | Mechanism |
|---|---|
| Kubernetes | `strategy: RollingUpdate` (`maxSurge: 1`, `maxUnavailable: 0`), readiness and liveness probes, `minReadySeconds: 10`, `progressDeadlineSeconds: 120`, PodDisruptionBudget `minAvailable: 1` |
| Release | `helm upgrade --install --atomic --timeout 5m`. A release whose pods never become Ready is **rolled back automatically** to the previous revision; Jenkins then runs `helm history` and marks the build failed |
| Gateway | Requests go to ready endpoints only. On a target error, agentgateway retries once on another endpoint (`TO VERIFY`: retry policy fields). The federated MCP backend uses `failureMode: FailOpen`, so one unhealthy server does not hide the other servers' tools |
| Application | `feature-mcp` falls back to an in-process last-known-good cache (marked `stale: true`) when the online store times out. `ml-mcp` returns a typed `MODEL_UNAVAILABLE` error and never invents a prediction |

The proof is a deliberately broken image tag (readiness fails). Expected result: `helm --atomic` rolls back, there is no client error during the attempt, and the Locust graph stays flat.

## Authentication and authorization summary

| Who / what | AuthN | AuthZ |
|---|---|---|
| Humans to UIs | NGINX basic auth (R42) | — |
| External programs to the Web API | NGINX API key | Per-key rate limit |
| Agents to the LLM / MCP / A2A | agentgateway API key or actor JWT | CEL rules per route and tool |
| Pods to data stores | Per-service DB users (CloudNativePG managed roles), MinIO access keys per service | Least-privilege grants: `feature-mcp` read-only on the feast DB; the A/B eval reader is read-only (already in `llm/ab_eval.py`) |
| Pods to Vault | Kubernetes auth (ESO service account) | Vault policy per path prefix (`infra/ansible/roles/vault/files/external-secrets.hcl`) |
| Jenkins to Vault | Vault AppRole for the Jenkins Vault plugin (`TO VERIFY` plugin config) | Read-only policy on `edai/jenkins/*`, `edai/langfuse`, `edai/api-clients` |
| Jenkins to GCP | VM service account (Artifact Registry writer, GKE developer); no key files | IAM |

## Centralized secret management (R54)

- **Vault on the VM:** raft storage, Cloud KMS auto-unseal, KV v2 at `secret/` (Ansible role `vault`, already implemented).
- **Kubernetes:** External Secrets Operator with `ClusterSecretStore vault` (already in `infra/k8s/base/secret-store.yaml`). Every application Secret is an `ExternalSecret`.
- **Jenkins:** credentials come from Vault through the plugin, never stored in Jenkinsfiles or job configs.
- **Langfuse:** keys are written to Vault by Ansible.
- **Planned additions:**
  - enable a Vault audit device, writing to the VM disk and shipped to Elasticsearch (Fluent Bit on the VM is `OPTIONAL`);
  - one policy per consumer.
- **Proof for R54:**
  - Vault UI or CLI listing of the paths (values hidden);
  - an ExternalSecret `SecretSynced` status;
  - a Jenkins build log showing a masked credential pulled from Vault.

## HTTPS and domain (R43)

- Cloud DNS wildcard `*.edai.<domain>` → static IP (Terraform `dns`).
- cert-manager `ClusterIssuer` (`letsencrypt-staging` first, then `letsencrypt-prod`), HTTP-01 through NGINX.
- `VirtualServer.spec.tls.cert-manager.cluster-issuer` plus `redirect.enable` give HTTPS-only access.
- The domain is `NEEDS CLARIFICATION`.

## Service mesh evaluation (`NOT A RUBRIC ITEM`)

| Option | Gain | Cost | Decision |
|---|---|---|---|
| Istio (sidecar or ambient) | mTLS between pods, L7 policy | ~3 GB RAM control plane and proxies; GKE Sandbox (gVisor) pods do not support sidecar injection reliably; extra failure modes for KServe and llm-d | **Not installed** |
| NetworkPolicy (Dataplane V2) + gateway authN/authZ | Blocks direct paths; identity checks at every agent hop | Pod-to-pod traffic is not encrypted inside the VPC | **Chosen** |

`OPTIONAL IMPROVEMENT`: Istio ambient mode limited to `mcp` and `llm`, if in-cluster encryption becomes a requirement.

## Dependencies

- Gateway API CRDs, agentgateway, NGINX, cert-manager, ESO, Vault (P1).
- Substrate `EgressPolicy` (P7).
- MCP servers (P6).

## Implementation tasks

| Task | Content |
|---|---|
| T06 | Vault seeding |
| T08 | TLS / DNS |
| T29 | LLM gateway on llm-d |
| T39 | MCP Helm rolling update + fallback |
| T42 | `api.` HTTPS |
| T43 | MCP gateway |
| T47 | A2A gateway |
| T51 | kagent UI auth |
| T52 | Jenkins Vault credentials |

## Technology choices

| Need | Choice |
|---|---|
| External edge | F5 NGINX Ingress Controller with VirtualServer/Policy CRDs. The community ingress-nginx project was retired in 2026; see `docs/edai2_infrastructure_design.md` sources |
| Agent traffic | agentgateway (rubric tutorial) |
| Secrets | Vault + ESO |

## Configuration requirements

Most of this is already in the repo:
- htpasswd and API-key Secrets from Vault;
- `AgentgatewayPolicy` per route (`llm-traffic` and `llm-frontend` exist; planned: `mcp-auth`, `a2a-auth`);
- NetworkPolicies per namespace;
- `EgressPolicy` per agent pool.

## Testing

Negative tests, one script per gateway, run after each deploy in the smoke stage:

| Case | Expected |
|---|---|
| No credential | 401 |
| Wrong agent calling a forbidden tool | 403 |
| Over the limit | 429 |
| PII prompt | 451 |
| Direct pod-to-MCP connection from `agents` | Timeout / refused |
| Agent egress to the Internet | Denied |
| Plain-HTTP UI request | 301 to HTTPS |

## Acceptance criteria

| Row | Criterion |
|---|---|
| R05, R23, R24 | YAML linked; every negative test passes; each policy has its reason documented |
| R18 | Rolling update with zero failed requests under Locust load; automatic rollback of a broken release shown |
| R37–R42 | Each UI reachable only via its host, with a login prompt; 429 demonstrated |
| R43 | A valid certificate on `api.` |
| R54 | ExternalSecrets synced, Jenkins masked credential, and no secret in Git (a `gitleaks` stage in CI is `OPTIONAL`) |

## Expected evidence

Screenshots for:
- the browser login prompt for each UI;
- curl outputs for 401 / 403 / 429 / 451;
- the certificate viewer;
- `kubectl get externalsecrets -A`;
- the Vault path list;
- the Helm history showing an automatic rollback;
- the NetworkPolicy denial.

These go into `docs/edai2/gateway-security.md` (planned).
