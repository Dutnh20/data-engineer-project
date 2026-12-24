# 04 — Infrastructure Plan

Covers rubric rows **R44** (Terraform), **R45** (Ansible), **R54** (Vault) and **R37–R43** (NGINX, domain, HTTPS).
It is also the platform for every other row.

Labels used in the tables:
- `verified`: the chart or image version was confirmed to exist during this session (registry lookup or a dry-run).
- `TO VERIFY`: must be checked in task T03 before use, per planning rule 7.
- **T03 (2026-12-11) pinned every `TO VERIFY` version in this file.** The pinned values are in [docs/edai2/infrastructure.md](../edai2/infrastructure.md) §1 and supersede the labels below.
- All resource figures are **estimates** to be replaced by measurements after the first deployment.

## 1. Service inventory

Resources are written as requests (CPU / memory), all `estimate`.

**Cluster platform**

| Service | Technology | Deployment Type | Namespace | Dependencies | Persistent Storage | Resource Estimate |
|---|---|---|---|---|---|---|
| NGINX Ingress Controller | F5 NGINX Ingress chart 2.9.2 (`verified`) | Helm, 2 replicas, pool serving | `ingress` | Static IP, cert-manager | — | 2 × 0.2 CPU / 256 Mi |
| cert-manager | v1.21.3 (`verified`) | Helm | `cert-manager` | NGINX (HTTP-01) | — | 0.1 CPU / 256 Mi |
| External Secrets Operator | 2.15.0 (`verified`) | Helm | `external-secrets` | Vault on VM | — | 0.1 CPU / 256 Mi |
| KEDA | `TO VERIFY` | Helm | `keda` | Prometheus (trigger source) | — | 0.2 CPU / 512 Mi |
| kube-prometheus-stack | 95.0.0 (`verified`) | Helm | `monitoring` | — | PVC 30 Gi (Prometheus) | 1.5 CPU / 4 Gi |
| Prometheus PushGateway | 3.11.2 (`verified`) | Helm | `monitoring` | Prometheus | — | 0.05 CPU / 64 Mi |
| Elasticsearch + Kibana | ECK operator, `TO VERIFY` | Operator + CRs | `logging` | — | PVC 30 Gi | 1 CPU / 3 Gi |
| Fluent Bit | `TO VERIFY` | Helm DaemonSet | `logging` | Elasticsearch | — | 0.05 CPU / 64 Mi per node |
| OpenTelemetry Collector | `TO VERIFY` | Helm | `tracing` | Jaeger | — | 0.2 CPU / 256 Mi |
| Jaeger | `TO VERIFY` | Helm / operator | `tracing` | Elasticsearch | Uses Elasticsearch | 0.3 CPU / 512 Mi |

**Data platform**

| Service | Technology | Deployment Type | Namespace | Dependencies | Persistent Storage | Resource Estimate |
|---|---|---|---|---|---|---|
| MinIO / Silo | `pgsty/silo:RELEASE.2026-10-18T00-00-00Z` (same image as local) | StatefulSet | `data` | — | PVC 50 Gi | 0.5 CPU / 1 Gi |
| PostgreSQL + pgvector | CloudNativePG, `TO VERIFY` | Operator, 1 instance | `data` | — | PVC 30 Gi | 1 CPU / 2 Gi |
| Kafka | Strimzi KRaft, 1 broker, `TO VERIFY` | Operator | `data` | — | PVC 20 Gi | 1 CPU / 2 Gi |
| Airflow | Official chart, KubernetesExecutor, `TO VERIFY` | Helm | `airflow` | PostgreSQL, MinIO (logs) | — | 1 CPU / 3 Gi + task pods |
| DataHub | Official chart, `TO VERIFY` | Helm | `datahub` | Kafka, PostgreSQL, search index | PVC 20 Gi (search) | 1.5 CPU / 5 Gi |
| Feast feature server | Feast, `TO VERIFY` | Deployment (`feast serve`) | `feature-store` | PostgreSQL (online, registry), MinIO (offline) | — | 0.3 CPU / 512 Mi |
| Stream feature push job | Existing Spark 3.5 image (`spark_jobs/`) | Deployment, 1 replica, continuous trigger | `feature-store` | Kafka, Feast server | Checkpoint on MinIO | 1 CPU / 2 Gi |

**ML platform**

| Service | Technology | Deployment Type | Namespace | Dependencies | Persistent Storage | Resource Estimate |
|---|---|---|---|---|---|---|
| MLflow | `TO VERIFY` | Deployment | `ml` | PostgreSQL, MinIO | — | 0.3 CPU / 512 Mi |
| Kubeflow Pipelines (standalone) | `TO VERIFY` | Kustomize | `kubeflow` | MinIO, its own metadata DB | PVC 20 Gi | 1.5 CPU / 3 Gi |
| KServe controller (Standard mode) | v0.21.0: `kserve-crd`, `kserve-resources`, `kserve-runtime-configs` (T03) | Helm | `kserve` | cert-manager | — | 0.2 CPU / 512 Mi |
| Purchase-propensity InferenceService | Model-inside-image, in-house | KServe CR | `kserve-models` | — | — | 0.5 CPU / 1 Gi |

**LLM platform**

| Service | Technology | Deployment Type | Namespace | Dependencies | Persistent Storage | Resource Estimate |
|---|---|---|---|---|---|---|
| llm-d router (standalone mode, EPP + Envoy) | llm-d v1.1.0: chart `oci://ghcr.io/llm-d/charts/llm-d-router-standalone` v1.1.0, GAIE v1.6.2 (`verified`, T03) | Helm | `llm` | GAIE CRDs | — | 0.5 CPU / 1 Gi |
| vLLM model server | `vllm/vllm-openai:v0.34.0` (`verified`; the version llm-d v1.1.0 tests) through the llm-d model-server kustomize overlay | Deployment, 1 replica (2 during benchmark) | `llm` | GPU node, MinIO (LoRA adapters) | PVC 100 Gi model cache | 4 CPU / 20 Gi / 1 × L4 each |
| agentgateway controller + proxy | v1.8.1 (`verified`) | Helm + Gateway | `agentgateway-system` | Gateway API CRDs v1.7.0 (`verified`) | — | 2 × 0.3 CPU / 256 Mi |

**Agent platform and MCP servers**

| Service | Technology | Deployment Type | Namespace | Dependencies | Persistent Storage | Resource Estimate |
|---|---|---|---|---|---|---|
| kagent controller + UI | kagent 1.x (CRDs 1.0.1 `verified`; controller chart `TO VERIFY`) | Helm | `kagent` | PostgreSQL (external), Agent Substrate | — | 0.5 CPU / 1 Gi |
| Agent Substrate (router, WorkerPool) | kagent 1.x runtime, `TO VERIFY` | Installed with kagent | `kagent` (WorkerPool on pool `agents`) | GCS (snapshots), gVisor | GCS bucket | Per worker: 1 CPU / 1 Gi (chart default) |
| Coordinator, Agent 1, Agent 2 | kagent `Agent` (`api.kagent.dev/v1alpha3`) | Substrate actors | `agents` | agentgateway | — | Shares WorkerPool capacity |
| agentregistry + UI | `oci://ghcr.io/agentregistry-dev/agentregistry/charts/agentregistry`, version `TO VERIFY` | Helm, catalog only | `agentregistry` (new) | PostgreSQL (external; the bundled one is dev-only) | — | 0.3 CPU / 512 Mi |
| feature-mcp (Web API + MCP) | FastAPI, in-house | Helm `helm/feature-mcp` (planned), 2+ replicas | `mcp` (new) | Feast online store | — | 2 × 0.25 CPU / 256 Mi |
| rag-mcp | FastAPI + CPU embedding model, in-house | Helm (planned), 2 replicas | `mcp` | Feast online store (pgvector) | — | 2 × 0.5 CPU / 1 Gi |
| ml-mcp | FastAPI, in-house | Helm (planned), 2 replicas | `mcp` | Feast online store, KServe | — | 2 × 0.25 CPU / 256 Mi |

**VM `edai-ops`** (the whole VM is e2-standard-8 / 32 GB, 200 GB disk, `estimate`)

| Service | Technology | Deployment Type | Namespace | Dependencies | Persistent Storage | Resource Estimate |
|---|---|---|---|---|---|---|
| Jenkins | `jenkins/jenkins:lts-jdk21` (`verified` tag) | Docker Compose on VM, deployed by Ansible | — | Docker, Vault | VM disk | 2 CPU / 4 Gi |
| Vault | `hashicorp/vault:1.21` (`verified` tag) | Docker Compose on VM | — | Cloud KMS (unseal) | VM disk (raft) | 0.5 CPU / 512 Mi |
| Langfuse v3 | `langfuse/langfuse:3`, worker, `postgres:17`, `clickhouse-server:25.8`, `redis:8`, Silo (all `verified` tags) | Docker Compose on VM | — | — | VM disk | 3 CPU / 8 Gi |

`ASSUMPTION`: GKE runs the `ml_history` profile (200 000 orders, `configs/ml_history.json`), not the 100 GB set. The 100 GB set stays
local as EDAI-1 evidence, which keeps PVC sizes and cost small.

## 2. Kubernetes cluster

`ARCHITECTURE DECISION`, from the existing `infra/terraform/gke`:

- Zonal GKE Standard cluster `edai-gke` in `asia-southeast1-b`, with Dataplane V2 (NetworkPolicy), private nodes,
  Workload Identity, and control-plane authorized networks.
- Required change: `max_node_count` of the gpu pool goes from 1 to **2** (task T04).

| Pool | Machine | Nodes | Taint / runtime | Workloads |
|---|---|---|---|---|
| `platform` | e2-standard-8 | 2–3 | none | Stateful data services, Airflow, DataHub, KFP, MLflow, observability, operators |
| `serving` | e2-standard-4 | 1–4 | `workload=serving:NoSchedule` | NGINX, agentgateway, MCP servers, KServe predictor, Feast server, kagent, agentregistry |
| `agents` | e2-standard-4, COS containerd, GKE Sandbox | 1–3 | gVisor | Agent Substrate workers (agent actors only) |
| `gpu` | g2-standard-8 (1 × L4 each) | **0–2** | `nvidia.com/gpu` | vLLM pods, LoRA training Job, benchmark Jobs |

**Co-location rules:**

- Agents never share nodes with data services, because agents run LLM-directed code.
- GPU nodes host only GPU workloads and their short-lived clients (benchmark and eval Jobs, which reuse the cached image).
- Stateful services stay on `platform`, so autoscaling `serving` never moves a persistent disk (PD).

**Kubernetes version:**

- Confirmed in T03: kagent 1.x needs Kubernetes ≥ 1.37, because Agent Substrate uses the `PodCertificateRequest` and `ClusterTrustBundle` APIs.
  Which GKE channel offers 1.37 is checked in T01 with `gcloud container get-server-config`.
- The release channel (currently `REGULAR` in Terraform) must offer it. Otherwise switch to `RAPID` or pin a version.

## 3. VM

- `edai-ops` (e2-standard-8, Ubuntu 24.04, 200 GB, internal IP 10.10.16.10, no public IP, OS Login, SSH through IAP),
  provisioned by `infra/terraform/vm` and configured by `infra/ansible`.
- **Why on the VM:**
  - Jenkins needs a Docker daemon for builds.
  - Vault must not depend on the cluster it serves secrets to.
  - Langfuse v3 brings four stateful dependencies.
  - All three survive cluster teardown.

## 4. Network

From `infra/terraform/network`; already implemented.

| Item | Value |
|---|---|
| VPC | `edai-vpc` |
| Subnet `gke` | 10.10.0.0/20, pods 10.20.0.0/14, services 10.30.0.0/20 |
| Subnet `ops` | 10.10.16.0/24 |
| Control plane | 172.16.0.0/28 (private endpoint) plus authorized external CIDRs |
| Egress | Cloud Router + Cloud NAT |
| Firewall | IAP range → VM on 22/3000/8080/8200; pods + nodes → VM on 3000 (Langfuse) and 8200 (Vault); control plane → nodes on 8443/9443/15017 (webhooks) |

**In-cluster NetworkPolicies (planned):**

- Default deny in `agents`, `mcp` and `llm`.
- `mcp` and `llm` accept traffic only from `agentgateway-system` and `monitoring`.
- Agent actors egress only to agentgateway, DNS and Langfuse; enforced by Substrate egress default-deny plus `EgressPolicy`.

## 5. Storage

- StorageClass `standard-rwo-retain` (pd-balanced, `Retain`, `WaitForFirstConsumer`) already exists in `infra/k8s/base/storageclass.yaml`.
  It is used by every PVC that holds data that cannot be rebuilt.
- PVCs (`estimate`):

  | PVC | Size |
  |---|---|
  | MinIO | 50 Gi |
  | PostgreSQL | 30 Gi |
  | Kafka | 20 Gi |
  | Prometheus | 30 Gi |
  | Elasticsearch | 30 Gi |
  | DataHub search | 20 Gi |
  | KFP | 20 Gi |
  | vLLM model cache | 100 Gi |

- No PVC (rebuildable or stateless): Grafana (dashboards are ConfigMaps), MCP servers, agentgateway, KServe predictor, Feast server.
- **GCS:** Terraform state (`bootstrap`) and Substrate snapshots (`storage` module, Workload Identity binding via `substrate_ksa`).

## 6. Helm charts and installers

| Component | Chart / source | Version |
|---|---|---|
| Gateway API CRDs | `standard-install.yaml` | v1.7.0 (`verified`) |
| External Secrets | `oci://ghcr.io/external-secrets/charts/external-secrets` | 2.15.0 (`verified`) |
| cert-manager | `oci://quay.io/jetstack/charts/cert-manager` | v1.21.3 (`verified`) |
| kube-prometheus-stack | `oci://ghcr.io/prometheus-community/charts/kube-prometheus-stack` | 95.0.0 (`verified`) |
| PushGateway | `oci://ghcr.io/prometheus-community/charts/prometheus-pushgateway` | 3.11.2 (`verified`) |
| NGINX Ingress | `oci://ghcr.io/nginx/charts/nginx-ingress` | 2.9.2 (`verified`) |
| agentgateway CRDs + controller | `oci://cr.agentgateway.dev/charts/agentgateway-crds`, `.../agentgateway` | v1.8.1 (`verified`) |
| kagent CRDs | `oci://ghcr.io/kagent-dev/kagent/helm/kagent-crds` | 1.0.1 (`verified`) |
| kagent controller + Substrate | kagent install (per the Substrate docs) | `TO VERIFY` |
| llm-d router | `oci://ghcr.io/llm-d/charts/llm-d-router-standalone` (from `guides/env.sh`, llm-d v1.1.0) | v1.1.0 (`verified`) |
| GAIE CRDs | `v1-manifests.yaml` of gateway-api-inference-extension | `TO VERIFY` (from `env.sh`) |
| agentregistry | `oci://ghcr.io/agentregistry-dev/agentregistry/charts/agentregistry` | `TO VERIFY` |
| KEDA, ECK, Fluent Bit, OTel Collector, Jaeger, CloudNativePG, Strimzi, Airflow, DataHub, MLflow, KFP, KServe, Feast | Official charts / manifests | `TO VERIFY` (T03) |
| In-house | `helm/feature-mcp`, `helm/rag-mcp`, `helm/ml-mcp` (planned); `helm/llm-server` (to be retired, see 02) | — |

Install order is a single ordered script, extending `infra/helm/install.sh`. Every Helm release uses `helm upgrade --install --atomic`
so that a failed release is rolled back automatically.

## 7. Terraform modules (`infra/terraform/`)

Existing; run through `tf.sh <module> <cmd>`. Each module has its own state prefix in the GCS bucket.

| Module | Creates | Change needed |
|---|---|---|
| `bootstrap` | APIs, tfstate bucket (versioned, `prevent_destroy`) | — |
| `network` | VPC, subnets, router, NAT, firewalls | — |
| `registry` | Artifact Registry `edai` with cleanup policies | — |
| `iam` | Service accounts for nodes and the VM; KMS keyring and `vault-unseal` key | Possibly a Workload Identity SA for KServe/Feast access to GCS (not needed while MinIO is used) |
| `storage` | Substrate snapshot bucket, `edai-substrate` SA, optional WI binding | Set `substrate_ksa` once the Substrate service account name is known (T44) |
| `budget` | Billing budget + email alerts | — |
| `gke` | Cluster + 4 pools | **gpu pool max 1 → 2** (T04); verify Kubernetes version and channel (T03) |
| `vm` | `edai-ops` VM with a fixed internal IP | — |
| `dns` | Static IP, managed zone, `*.edai` wildcard record | Domain `NEEDS CLARIFICATION` |

## 8. Ansible roles (`infra/ansible/`)

Existing; `playbooks/ops.yml`.

| Role | Purpose |
|---|---|
| `common` | Packages, timezone, base directory, controller secrets directory |
| `docker` | Docker CE + Compose plugin |
| `vault` | Vault (raft, KMS auto-unseal), init, KV v2, ESO policy, Kubernetes auth role |
| `jenkins` | Custom image (plugins, JCasC), Docker socket, Vault-backed credentials (plugin config to add in T52) |
| `langfuse` | Langfuse v3 stack, headless init, keys written to Vault `secret/edai/langfuse` |

## 9. Ingress routes (NGINX VirtualServer, TLS by cert-manager)

| Host | Backend | Auth | Rate limit | Rubric |
|---|---|---|---|---|
| `grafana.edai.<domain>` | `monitoring/kube-prometheus-stack-grafana:80` | Basic auth | Shared policy | R37 (manifest exists) |
| `kibana.edai.<domain>` | `logging/kibana:5601` | Basic auth | Shared policy | R38 |
| `jaeger.edai.<domain>` | `tracing/jaeger-query:16686` | Basic auth | Shared policy | R39 |
| `agents.edai.<domain>` | `kagent/kagent-ui` | Basic auth | 10 r/s per IP, burst 20 | R40, R42 |
| `registry.edai.<domain>` | `agentregistry/agentregistry:12121` | Basic auth | Shared policy | R41 |
| `api.edai.<domain>` | `mcp/feature-mcp` (REST paths only) | API key header | Per-client limit | R43 |
| `llm.edai.<domain>` | `agentgateway-system/agentgateway-proxy:80` | agentgateway API key | NGINX per IP + agentgateway per client | R05 (manifest exists) |
| Airflow, MLflow, KFP, DataHub UIs | `kubectl port-forward` by default | — | — | `OPTIONAL IMPROVEMENT`: expose them with basic auth for screenshots |

## 10. Secrets (Vault KV v2 paths; values never committed)

| Vault path (`secret/…`) | Consumer | Status |
|---|---|---|
| `edai/grafana` | Grafana admin (ESO) | Defined in `infra/k8s/base/grafana-admin.yaml` |
| `edai/ingress` | NGINX htpasswd | Defined in `infra/k8s/ingress/policies.yaml` |
| `edai/llm-api-keys` | agentgateway API keys, one per client (`kagent`, `abeval`, `bench`, later one per agent) | Defined |
| `edai/llm-s3` | vLLM adapter download, LoRA upload | Defined |
| `edai/warehouse-reader` | `llm/ab_eval.py` | Defined |
| `edai/langfuse` | Jenkins prompt fetch | Written by the Ansible role |
| `edai/minio`, `edai/postgres/<db>`, `edai/kafka` | Data services | Planned |
| `edai/airflow`, `edai/mlflow`, `edai/feast` | Platform services | Planned |
| `edai/kagent-db`, `edai/agentregistry-db` | Agent platform | Planned |
| `edai/mcp-clients` | Per-agent MCP and A2A credentials at agentgateway | Planned |
| `edai/api-clients` | Web API keys for `api.` | Planned |
| `edai/jenkins/*` | Git token, registry and arctl credentials (GCP access uses the VM service account, no key file) | Planned |
| `edai/hf-token` | llm-d expects secret `llm-d-hf-token`; Qwen3-4B does not need a token | Planned; `ASSUMPTION` that a placeholder is acceptable |

## 11. Environment variables (names only)

| Service | Variables |
|---|---|
| MCP servers | `FEAST_REPO_PATH` or `FEAST_FEATURE_SERVER_URL`, `KSERVE_URL`, `EMBEDDING_MODEL`, `OTEL_EXPORTER_OTLP_ENDPOINT`, `LOG_LEVEL`, `API_KEYS_FILE` |
| Stream push job | `KAFKA_BOOTSTRAP_SERVERS`, `FEAST_PUSH_URL`, `CHECKPOINT_URI`, `AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY` (from Secret) |
| Airflow tasks | `MINIO_ENDPOINT`, `FEAST_REPO_PATH`, `DATAHUB_GMS`, `EMBEDDING_MODEL` |
| KFP components | `MLFLOW_TRACKING_URI`, `MLFLOW_S3_ENDPOINT_URL`, `FEAST_REPO_PATH` |
| LLM Jobs | `S3_ENDPOINT_URL`, `LLM_API_KEY`, `WAREHOUSE_DSN`, `OPENAI_API_KEY` (bench), `HF_HOME` (already in `infra/k8s/llm/jobs/`) |
| Jenkins | `VAULT_ADDR`, `REGISTRY`, `LANGFUSE_HOST` (credentials injected by the Vault plugin) |
