# 03 — Target Architecture

## Diagram conventions (RUBRIC REQUIREMENT R02)

- Every box is a **deployable unit**: a Kubernetes workload, a VM service or a managed cloud service. Libraries and SDKs
  (Feast SDK, MLflow client, MCP SDK) are never drawn as boxes; they are mentioned on the arrows of the unit that embeds them.
- **Solid arrow `-->`** is data flow. It points from the producer of the data to its consumer, and the label names the data.
- **Thick arrow `==>`** is a service invocation that transfers no business data: a trigger, schedule or deploy command.
- **Dashed arrow `-.->`** is a developer-only or background flow (not on the end-user path). It is used sparingly.
- Arrows are numbered per flow. U = end-user flow, D = data or batch flow, C = CI/CD flow, O = operations.
  Every diagram has a numbered description below it.
- External services are drawn outside the `GKE` / `VM` subgraphs.

## 1. High-level system architecture

```mermaid
flowchart LR
    USER(["End user<br/>(browser)"])
    DEV(["Developer"])

    subgraph EXT["External / managed (GCP)"]
        DNS["Cloud DNS<br/>*.edai.&lt;domain&gt;"]
        AR["Artifact Registry"]
        GCS["GCS<br/>snapshots"]
    end

    subgraph VM["VM edai-ops (Docker Compose, Ansible)"]
        JEN["Jenkins"]
        VAULT["Vault"]
        LF["Langfuse"]
    end

    subgraph GKE["GKE cluster edai-gke"]
        NGX["NGINX Ingress<br/>(TLS, basic auth, rate limit)"]
        KUI["kagent UI"]
        REG["agentregistry + UI"]
        COORD["Coordinator agent"]
        A1["Agent 1<br/>Data/RAG"]
        A2["Agent 2<br/>ML + RAG"]
        AGW["agentgateway<br/>LLM · MCP · A2A"]
        FMCP["feature-mcp<br/>(Web API + MCP)"]
        RMCP["rag-mcp"]
        MMCP["ml-mcp"]
        KS["KServe predictor<br/>(model in image)"]
        LLMD["llm-d router"]
        VLLM["vLLM pods<br/>(L4 GPU)"]
        PG[("PostgreSQL + pgvector<br/>Feast online store")]
        MINIO[("MinIO<br/>lake + Feast offline")]
        KAFKA["Kafka"]
        AF["Airflow"]
        PUSH["Stream feature<br/>push job"]
        KFP["Kubeflow Pipelines"]
        MLF["MLflow"]
        DH["DataHub"]
        OBS["Prometheus · Grafana<br/>Elasticsearch · Kibana · Jaeger"]
    end

    USER -->|"U1. chat request (HTTPS)"| NGX
    NGX -->|"U2. chat request"| KUI
    KUI -->|"U3. user task"| COORD
    COORD -->|"U4. sub-task (A2A)"| AGW
    AGW -->|"U5. sub-task"| A1
    AGW -->|"U5. sub-task"| A2
    A1 -->|"U6. MCP tool call"| AGW
    A2 -->|"U6. MCP tool call"| AGW
    AGW -->|"U7. tool call"| FMCP
    AGW -->|"U7. tool call"| RMCP
    AGW -->|"U7. tool call"| MMCP
    PG -->|"U8. features, chunks, vectors"| FMCP
    PG -->|"U8. nearest chunks"| RMCP
    PG -->|"U8. online features"| MMCP
    MMCP -->|"U9. feature vector"| KS
    COORD -->|"U10. prompt (OpenAI API)"| AGW
    AGW -->|"U11. prompt"| LLMD
    LLMD -->|"U12. prompt"| VLLM

    KAFKA -->|"D1. click/payment events"| PUSH
    PUSH -->|"D2. streaming features (push)"| PG
    PUSH -->|"D2. streaming features (push)"| MINIO
    MINIO -->|"D3–D4. raw text, offline features (RAG + materialize DAGs)"| AF
    AF -->|"D5. chunk embeddings, materialized features"| PG
    AF -->|"D6. lineage, assertions"| DH
    MINIO -->|"D7. training data (offline store)"| KFP
    KFP -->|"D8. model, metrics, dataset"| MLF

    DEV -.->|"C1. git push"| JEN
    LF -->|"C2. system prompts"| JEN
    VAULT -->|"C3. credentials"| JEN
    JEN -->|"C4. images"| AR
    AR -->|"C5. images"| GKE
    JEN -.->|"C6. publish agent / MCP metadata"| REG
    VAULT -->|"O1. secrets (External Secrets)"| GKE
    AGW -.->|"O2. metrics, traces"| OBS
    VLLM -.->|"O2. metrics"| OBS
    COORD -.->|"O3. actor snapshots"| GCS
    DNS -->|"O4. resolve hosts"| USER
```

**End-user flow (U):**

| Step | Flow |
|---|---|
| U1–U3 | The user chats through NGINX (HTTPS, basic auth, rate limit) with the kagent UI, which hands the task to the Coordinator |
| U4–U5 | The Coordinator delegates sub-tasks to Agent 1 / Agent 2 **only through agentgateway (A2A)** |
| U6–U9 | Agents call MCP tools **only through agentgateway (MCP)**. The MCP servers read the Feast online store; `ml-mcp` sends the feature vector to KServe |
| U10–U12 | Every agent (only the Coordinator is drawn) reaches the LLM through agentgateway (LLM role) → llm-d router → vLLM |

**Data flow (D):**

| Step | Flow |
|---|---|
| D1–D2 | Streaming features are pushed online and offline |
| D3–D6 | Airflow runs the RAG and materialization pipelines and reports lineage to DataHub |
| D7–D8 | KFP trains from the offline store and logs to MLflow |

**CI/CD flow (C):** Jenkins builds with secrets from Vault and system prompts from Langfuse, pushes images, deploys, and publishes catalog entries.

**Operations (O):**

| Step | Flow |
|---|---|
| O1 | Vault secrets synced into the cluster |
| O2 | Telemetry |
| O3 | Substrate snapshots |
| O4 | DNS |

## 2. Deployment architecture

```mermaid
flowchart TB
    subgraph GCP["GCP project (Terraform: infra/terraform)"]
        IP["Regional static IP<br/>(dns module)"]
        DNS["Cloud DNS zone"]
        NAT["Cloud NAT"]
        AR["Artifact Registry 'edai'"]
        GCS1["GCS tfstate bucket"]
        GCS2["GCS substrate snapshots"]
        KMS["Cloud KMS<br/>vault-unseal key"]
        subgraph VPC["VPC edai-vpc"]
            subgraph OPS["subnet ops 10.10.16.0/24"]
                VM["VM edai-ops e2-standard-8<br/>Jenkins · Vault · Langfuse<br/>(Ansible + Compose)"]
            end
            subgraph GKES["subnet gke 10.10.0.0/20 · pods 10.20.0.0/14 · services 10.30.0.0/20"]
                subgraph PPL["pool platform (e2-standard-8, 2–3)"]
                    P1["data: MinIO, PostgreSQL+pgvector, Kafka"]
                    P2["airflow, datahub, kubeflow, ml (MLflow)"]
                    P3["monitoring, logging, tracing, controllers"]
                end
                subgraph PSV["pool serving (e2-standard-4, 1–4, taint workload=serving)"]
                    S1["ingress (NGINX), agentgateway-system"]
                    S2["mcp (feature-mcp, rag-mcp, ml-mcp), kserve-models"]
                    S3["kagent (controller, UI), agentregistry, feature-store (Feast server)"]
                end
                subgraph PAG["pool agents (e2-standard-4, 1–3, gVisor)"]
                    G1["Agent Substrate WorkerPool workers<br/>(Coordinator, Agent 1, Agent 2 actors)"]
                end
                subgraph PGPU["pool gpu (g2-standard-8, 0–2 × L4)"]
                    U1["llm-d: vLLM pods (+ train/bench Jobs)"]
                end
            end
        end
    end

    DNS -->|"1. *.edai A record"| IP
    IP -->|"2. HTTPS traffic"| S1
    AR -->|"3. container images"| PPL
    AR -->|"3. container images"| PSV
    AR -->|"3. container images"| PGPU
    VM -->|"4. secrets via External Secrets"| P3
    KMS -->|"5. auto-unseal"| VM
    G1 -->|"6. actor snapshots"| GCS2
    PPL -->|"7. egress (images, model weights)"| NAT
    VM -.->|"8. terraform state (developer)"| GCS1
```

| Step | Description |
|---|---|
| 1–2 | A wildcard DNS record points to the static IP bound to the NGINX LoadBalancer Service |
| 3 | Nodes pull images from Artifact Registry with the node service account |
| 4 | External Secrets in the cluster reads Vault on the VM over the internal IP 10.10.16.10:8200 |
| 5 | Vault auto-unseals with Cloud KMS |
| 6 | Agent Substrate stores actor snapshots in GCS through Workload Identity |
| 7 | Private nodes reach the Internet (Hugging Face, registries) through Cloud NAT |
| 8 | Terraform state lives in GCS |

## 3. Data flow architecture

```mermaid
flowchart LR
    GEN["generator<br/>(Job)"]
    RAGGEN["RAG text generator<br/>(Job)"]
    KAFKA["Kafka<br/>edai.clickstream<br/>edai.payment_callbacks"]
    subgraph MINIO["MinIO (offline / lake)"]
        SRC[("source-department")]
        BRZ[("bronze")]
        SLV[("silver")]
        GLD[("gold + _features")]
        RAW[("rag-raw")]
        CHK[("feast offline:<br/>chunks, clickstream features")]
    end
    AF["Airflow tasks<br/>(KubernetesPodOperator)"]
    PUSH["stream push job<br/>(Spark Structured Streaming)"]
    FS["Feast feature server<br/>(push endpoint)"]
    PG[("PostgreSQL + pgvector<br/>Feast online store")]
    WH[("PostgreSQL warehouse")]
    DH["DataHub"]

    GEN -->|"D1. source Parquet"| SRC
    SRC -->|"D2. DP1 ingest"| AF
    AF -->|"D3. bronze copy"| BRZ
    BRZ -->|"D4. DP2"| AF
    AF -->|"D5. silver, gold"| GLD
    GLD -->|"D6. DP3 feature table feat_customer_orders_90d"| GLD
    GEN -->|"D7. events"| KAFKA
    KAFKA -->|"D8. events"| PUSH
    PUSH -->|"D9. windowed click/payment features"| FS
    FS -->|"D10. online write"| PG
    FS -->|"D10. offline write"| CHK
    RAGGEN -->|"D11. policy, FAQ, product text"| RAW
    RAW -->|"D12. raw documents"| AF
    AF -->|"D13. chunks + embeddings (offline)"| CHK
    GLD -->|"D14. batch features (materialize-incremental)"| AF
    CHK -->|"D14. chunk vectors (materialize-incremental)"| AF
    AF -->|"D15. online rows"| PG
    GLD -->|"D16. gold export"| WH
    AF -->|"D17. schema, lineage, assertions"| DH
```

| Step | Description |
|---|---|
| D1–D6 | EDAI-1 batch pipeline, unchanged in logic and moved to GKE |
| D7–D10 | Streaming features: the push job aggregates events and pushes with `ONLINE_AND_OFFLINE` (R12) |
| D11–D13 | RAG ingestion (R09) |
| D14–D15 | Incremental materialization offline → online (R11) |
| D16 | Warehouse export (EDAI-1) |
| D17 | Governance metadata (R10) |

## 4. RAG flow

```mermaid
flowchart LR
    subgraph ING["Ingestion (Airflow DAG edai_rag_pipeline)"]
        RAW[("MinIO rag-raw<br/>Markdown/JSON docs")]
        T1["task: load + clean"]
        T2["task: chunk<br/>(token windows + overlap)"]
        T3["task: embed<br/>(CPU embedding model)"]
        T4["task: write offline<br/>(Parquet, Feast source)"]
        T5["task: push online<br/>(Feast write_to_online_store)"]
        T6["task: validate"]
        T7["task: emit DataHub"]
    end
    OFF[("MinIO Feast offline<br/>document_chunks")]
    PG[("PostgreSQL pgvector<br/>Feast online")]
    DH["DataHub"]
    subgraph QRY["Query path"]
        AG["Agent 2<br/>ML + RAG"]
        GW["agentgateway<br/>(MCP)"]
        RM["rag-mcp"]
        LLM["agentgateway (LLM)<br/>→ llm-d → vLLM"]
    end

    RAW -->|"R1. documents"| T1
    T1 -->|"R2. clean text"| T2
    T2 -->|"R3. chunks + metadata"| T3
    T3 -->|"R4. chunks + vectors"| T4
    T4 -->|"R5. Parquet"| OFF
    T3 -->|"R6. chunks + vectors"| T5
    T5 -->|"R7. online rows"| PG
    PG -->|"R8. row counts, dims"| T6
    T6 -->|"R9. assertions, lineage"| T7
    T7 -->|"R10. metadata"| DH

    AG -->|"Q1. search_chunks(question)"| GW
    GW -->|"Q2. search_chunks"| RM
    PG -->|"Q3. top-k chunks (vector search)"| RM
    RM -->|"Q4. chunks + scores"| GW
    GW -->|"Q5. tool result"| AG
    AG -->|"Q6. question + chunks"| LLM
```

| Steps | Description |
|---|---|
| R1–R10 | Ingestion. Validation checks document count, chunk count, embedding dimension, null text and duplicate chunk IDs |
| Q1–Q6 | Answering. `rag-mcp` embeds the query with the **same** model and version recorded in the chunk metadata |

## 5. ML training and inference flow

```mermaid
flowchart LR
    OFF[("MinIO<br/>Feast offline store")]
    ORD[("MinIO gold<br/>fact_orders (labels)")]
    subgraph KFPP["Kubeflow Pipelines run"]
        K1["1. load<br/>(Feast get_historical_features)"]
        K2["2. split<br/>(time-based)"]
        K3["3. train"]
        K4["4. evaluate"]
        K5["5. register + alias"]
    end
    MLF["MLflow<br/>tracking + registry"]
    JEN["Jenkins<br/>(model pipeline)"]
    AR["Artifact Registry"]
    KS["KServe InferenceService<br/>(model inside image)"]
    PG[("Feast online store")]
    MM["ml-mcp"]
    AG2["Agent 2"]

    OFF -->|"M1. point-in-time features"| K1
    ORD -->|"M1. 7-day purchase labels"| K1
    K1 -->|"M2. training frame"| K2
    K2 -->|"M3. train/valid/test"| K3
    K3 -->|"M4. model"| K4
    K4 -->|"M5. metrics"| K5
    K1 -->|"M6. dataset (MLflow input)"| MLF
    K3 -->|"M6. params, model artifact"| MLF
    K5 -->|"M7. version + alias latest/production"| MLF
    MLF -->|"M8. production model artifact"| JEN
    JEN -->|"M9. model-in-image"| AR
    AR -->|"M10. image"| KS
    PG -->|"M11. online features"| MM
    MM -->|"M12. feature vector (V2 protocol)"| KS
    KS -->|"M13. prediction"| MM
    MM -->|"M14. tool result (via agentgateway)"| AG2
```

| Steps | Description |
|---|---|
| M1–M7 | Training (R13, R14). The alias `production` is set only when the evaluation gate passes |
| M8–M10 | Deployment (R15) |
| M11–M14 | Inference through the ML tool (R22) |

Gate: AUC not worse than the current `production` version, with a minimum threshold. `ASSUMPTION`: the threshold is fixed after the first baseline run.

## 6. Agent communication flow

```mermaid
sequenceDiagram
    autonumber
    actor U as End user
    participant N as NGINX Ingress
    participant K as kagent UI
    participant C as Coordinator agent
    participant G as agentgateway
    participant A1 as Agent 1 (Data/RAG)
    participant A2 as Agent 2 (ML + RAG)
    participant M as MCP servers
    participant L as llm-d → vLLM
    U->>N: HTTPS chat (basic auth)
    N->>K: forward
    K->>C: user task
    C->>G: LLM call: plan (model edai-chat)
    G->>L: prompt (API key, PII guard, rate limit)
    L-->>C: plan: needs customer data + prediction
    C->>G: A2A task to Agent 2 (JWT/API key)
    G->>A2: task
    A2->>G: MCP get_user_features(user_id)
    G->>M: feature-mcp
    M-->>A2: features
    A2->>G: MCP predict_purchase(user_id)
    G->>M: ml-mcp → KServe
    M-->>A2: probability
    A2->>G: MCP search_chunks(question)
    G->>M: rag-mcp
    M-->>A2: top-k chunks
    A2->>G: LLM call: compose answer
    G->>L: prompt
    L-->>A2: answer
    A2-->>C: result (via agentgateway)
    C->>G: A2A task to Agent 1 (optional data lookup)
    G->>A1: task
    A1-->>C: result (via agentgateway)
    C-->>K: final answer
    K-->>U: response
```

Rules: no arrow goes from agent to agent or from agent to MCP server directly. NetworkPolicy enforces this (see 08).
Every hop through `G` produces metrics and a trace span (see 10).

## 7. CI/CD flow

```mermaid
flowchart LR
    DEV(["Developer"])
    GH["Git hosting<br/>(GitHub)"]
    JEN["Jenkins (VM)"]
    VAULT["Vault"]
    LF["Langfuse"]
    AR["Artifact Registry"]
    GKE["GKE (helm upgrade --atomic)"]
    REG["agentregistry"]

    DEV -->|"C1. push / PR"| GH
    GH ==>|"C2. webhook"| JEN
    VAULT -->|"C3. credentials (Vault plugin)"| JEN
    JEN -->|"C4. test reports, coverage, mutmut score"| JEN
    JEN -->|"C5. image"| AR
    LF -->|"C6. system prompt (label production)"| JEN
    JEN -->|"C7. Helm release / Agent CR"| GKE
    GKE -->|"C8. health check result"| JEN
    JEN ==>|"C9. rollback on failure (helm --atomic / rollback)"| GKE
    JEN -->|"C10. publish metadata (arctl apply)"| REG
```

Stage order for every pipeline (see 09): checkout → unit tests and coverage gate → lint → mutation test on changed files (PR only)
→ build → push → deploy → health/smoke check → rollback on failure → publish to the registry (agents and MCP servers only).

## 8. Security architecture

```mermaid
flowchart LR
    NET(["Internet"])
    subgraph Z1["Edge (namespace ingress)"]
        NGX["NGINX Ingress<br/>TLS (cert-manager), basic auth,<br/>rate limit per client IP"]
    end
    subgraph Z2["Gateway (agentgateway-system)"]
        AGW["agentgateway<br/>API key / JWT, CEL authorization,<br/>rate limit, PII prompt guard"]
    end
    subgraph Z3["Sandboxed agents (pool agents, gVisor)"]
        AG["Agent actors<br/>default-deny egress<br/>+ EgressPolicy allow-list"]
    end
    subgraph Z4["Internal services"]
        MCP["MCP servers<br/>(NetworkPolicy: only from agentgateway)"]
        LLM["llm-d / vLLM<br/>(NetworkPolicy: only from agentgateway)"]
        DATA[("Data stores")]
    end
    subgraph Z5["Secrets"]
        VAULT["Vault (VM, KMS auto-unseal)"]
        ESO["External Secrets Operator"]
        JEN["Jenkins (Vault credentials)"]
    end

    NET -->|"S1. HTTPS only"| NGX
    NGX -->|"S2. authenticated UI/API traffic"| AGW
    NGX -->|"S2. UI traffic (Grafana, Kibana, Jaeger, kagent, registry)"| Z4
    AG -->|"S3. LLM, MCP, A2A calls (credential per agent)"| AGW
    AGW -->|"S4. authorized tool calls"| MCP
    AGW -->|"S4. prompts that pass PII guard"| LLM
    MCP -->|"S5. reads (least-privilege DB roles)"| DATA
    VAULT -->|"S6. secrets (Kubernetes auth)"| ESO
    ESO -->|"S7. Kubernetes Secrets"| Z4
    VAULT -->|"S8. CI credentials"| JEN
```

| Steps | Description |
|---|---|
| S1–S2 | The edge: HTTPS only, basic auth on every UI, rate limits (R42, R43) |
| S3–S4 | All agent traffic is authenticated and authorized at agentgateway (R05, R23, R24). Agents run sandboxed with default-deny egress (R20) |
| S5 | Least-privilege data access |
| S6–S8 | Secrets are centralized in Vault (R54); no secret lives in Git |

Service mesh: `NOT A RUBRIC ITEM`. Not used; see 08 for the rationale.
