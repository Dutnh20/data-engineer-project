# 05 — Data Platform Plan (RAG pipeline, Feast, data governance)

## Objective

`RUBRIC REQUIREMENT`:

| Row | Requirement |
|---|---|
| R09 | Airflow pipeline: text → chunks → embeddings stored in the feature store through Feast, with DataHub lineage |
| R10 | Data governance for that pipeline, as in EDAI-1 |
| R11 | Incremental materialization from the offline store to the online store |
| R12 | Streaming feature jobs pushing to the offline and online stores |

The same stores feed the Web API and MCP tools (R16, R22) and the training pipeline (R13).

## Architecture

See 03 §3 (data flow) and §4 (RAG flow). Summary:

```text
RAG corpus generator ──> MinIO rag-raw ──> Airflow edai_rag_pipeline ──> Feast offline (MinIO Parquet)
                                                              └─────────> Feast online (PostgreSQL + pgvector)
Gold feat_customer_orders_90d ──> Airflow edai_feast_materialize (incremental) ──> Feast online
Kafka ──> stream push job (Spark) ──> Feast feature server /push (ONLINE_AND_OFFLINE)
Every pipeline ──> DataHub (schema, lineage, assertions, ownership)
```

## Components

### 1. Synthetic RAG corpus generator

`ARCHITECTURE DECISION`, following the user decision of 2026-12-11.

- **Location:** a new `rag-corpus` sub-command in the existing `edai_generator` package. It reuses the config, seed, manifest and SHA256 helpers (`edai_generator/common.py`).
- **Document families, in Vietnamese and deterministic for a given seed:**

  | Family | Content |
  |---|---|
  | Shipping policy | One document per city (`Ho Chi Minh`, `Ha Noi`, `Da Nang`): delivery times and fees |
  | Returns and warranty | One document per category (`electronics`, `fashion`, `home`) and brand group |
  | FAQ | Payment retries, coupons, cancellations, order status values (`completed`, `pending`, `cancelled`) |
  | Product descriptions | Rendered from the existing `products` source table: name, category, brand, base price. A sample of N products is configurable |

- **Output:** Markdown files plus `manifest.json`, written to `s3://rag-raw/<corpus_version>/`. Each manifest entry holds `doc_id`, `doc_type`, `title`, `sha256` and `bytes`.
  A `_READY.json` marker is written last, the same convention as the EDAI-1 source upload.
- **No PII.** Contact details are fake and do not match real phone or email formats, so the agentgateway PII guard does not trip on RAG context.

### 2. Airflow DAG `edai_rag_pipeline` (R09, R10)

Every task is a `KubernetesPodOperator` running the RAG image.

| Task | Does | Output |
|---|---|---|
| `wait_ready` | Waits for `_READY.json` of the configured `corpus_version` | — |
| `load_clean` | Reads the Markdown, normalizes whitespace and Unicode NFC, strips Markdown syntax but keeps headings as context | Clean text |
| `chunk` | Token-window chunking with the embedding model's tokenizer: 256 tokens, overlap 32 (`ASSUMPTION`, tunable). `chunk_id = sha256(corpus_version, doc_id, chunk_index)[:16]` makes re-runs idempotent | Chunks + metadata |
| `embed` | CPU sentence embedding. Candidate `intfloat/multilingual-e5-small` (384-d, Vietnamese-capable; licence and version `TO VERIFY` T03). Batched, normalized vectors, `passage:` prefix as the model expects | Vectors |
| `write_offline` | Parquet `s3://feast-offline/document_chunks/corpus_version=<v>/` with `chunk_id, doc_id, doc_type, chunk_index, chunk_text, embedding, embedding_model, event_timestamp, created` | Offline source |
| `write_online` | Writes to the online store, either by `feast materialize` for the version's time range or by `write_to_online_store`. The exact API is chosen in T17 after the version check | Online rows + pgvector index |
| `validate` | Row counts (docs → chunks, offline = online), embedding dimension = 384, no empty text, unique `chunk_id`, every `doc_id` in the manifest. Any failure fails the DAG | `rag_report.json` |
| `emit_datahub` | Datasets, schema, lineage `rag-raw docs → chunks Parquet → Feast feature view document_chunks`, assertion results, owner and tags. Reuses `spark_jobs/datahub_emit.py` (`dataset_name`, `arrow_fields`, `build_mcps` pattern) | DataHub metadata |

### 3. Feast feature repository (`feature_repo/`, planned)

| Object | Definition | TTL |
|---|---|---|
| Entity `customer` | Join key `customer_id` (int64) | — |
| Entity `chunk` | Join key `chunk_id` (string) | — |
| FeatureView `customer_orders_90d` | Batch source: existing `feat_customer_orders_90d` Parquet under `s3://gold/_features/<feat_version>/` (`event_timestamp`, `created`). Features: `f_customer_total_orders_90d`, `f_customer_completed_orders_90d`, `f_customer_total_spend_vnd_90d`, `f_customer_avg_order_value_vnd_90d`, `f_customer_days_since_last_order` | 2 days (`ASSUMPTION`: the daily batch has a 1-day grace period) |
| FeatureView `customer_clickstream_live` | PushSource `clickstream_push`, whose batch source is `s3://feast-offline/clickstream_features/`. Features: `views_1h`, `add_to_cart_1h`, `checkouts_1h`, `distinct_products_1h` | 1 day |
| FeatureView `document_chunks` | Batch source: the RAG Parquet. Fields `chunk_text`, `doc_id`, `doc_type`, `embedding` (float array, vector index, cosine) | None (static until the next corpus version) |
| FeatureService `agent_customer_context` | `customer_orders_90d` + `customer_clickstream_live` | Used by `feature-mcp` and `ml-mcp` |
| FeatureService `purchase_model_v1` | Training features (06) | Used by KFP |

**Store configuration** (`feature_store.yaml`), `TO VERIFY` T03 before coding:

| Store | Choice |
|---|---|
| Registry | SQL registry on PostgreSQL (database `feast`) |
| Online store | PostgreSQL with `pgvector` enabled (database `feast`), needed for `document_chunks` vector retrieval |
| Offline store | Dask offline store over Parquet on MinIO, through `FileSource(s3_endpoint_override=...)`. T03 confirmed in the Feast 0.69.0 source that the Dask store uses the override for reads and for `offline_write_batch` (needed by push `ONLINE_AND_OFFLINE`) |

Fallback if the override fails in the T17 local test: the DuckDB offline store, which also supports `offline_write_batch`.
The PostgreSQL offline store is **not** a valid fallback: it lacks `offline_write_batch`, so R12 would break (risk K-04 in 15).

### 4. Airflow DAG `edai_feast_materialize` (R11)

- **Schedule:** hourly, with `catchup=False`. Task: `feast materialize-incremental {{ data_interval_end }}` in a `KubernetesPodOperator` using the feature-repo image.
- **Incremental by design:**
  - Feast stores the last materialized end time per feature view, so each run only moves rows newer than the previous run.
  - A follow-up task records rows written per feature view to `materialize_report.json` and to DataHub (as an assertion: rows ≥ 0, no failure).
- **Demo of "latest data":**
  1. Run DP3 with a new feature snapshot (`--snapshots`).
  2. Trigger the DAG.
  3. Read a customer through `feature-mcp`: the value changes. A second trigger with no new data writes 0 rows.

### 5. Streaming feature push job (R12)

- **Code:** a new `spark_jobs/stream_features_push.py` that reuses the DP4 functions in `spark_jobs/dp4_stream_to_silver.py`:
  - `make_spark`, `kafka_reader` and `parse` for reading and parsing;
  - the same watermark (15 min) and the same `dropDuplicatesWithinWatermark(event_id)` handling for late and duplicate events.
- **Logic:**
  - Clickstream events (`customer_id`, `product_id`, `event_type`, `event_ts`) are aggregated per `customer_id` over a sliding 1-hour window.
  - `foreachBatch` sends each micro-batch to the Feast feature server `POST /push` (`push_source_name=clickstream_push`, `to=online_and_offline`).
  - Feast writes the online row (PostgreSQL) and appends to the offline source (MinIO), which is exactly R12's "offline & online".
- **Deployment:** a Kubernetes Deployment (1 replica) with the processing-time trigger (1 min).
  - Checkpoint on MinIO; restarts resume from Kafka offsets.
  - Events come from the existing generator: the `plan-stream` + `produce` commands run as a Job.
- `ASSUMPTION`: anonymous browse events use a visitor ID in `customer_id`. They produce rows for IDs that are not in `dim_customer`, which is harmless.
  The feature-mcp response marks unknown customers explicitly.

### 6. Data governance in DataHub (R10)

- **Deployment:** DataHub on GKE, using the same emitter pattern as EDAI-1.
- **Datasets:**
  - `rag-raw` documents, chunk Parquet, Feast feature views (as datasets with schema);
  - `clickstream_features` offline Parquet.
- **Lineage:**
  - documents → chunks → feature view `document_chunks`;
  - Kafka topic → stream push job → `customer_clickstream_live`;
  - gold `feat_customer_orders_90d` → `customer_orders_90d`.
- **Assertions:** published from each `validate` task, the same approach as EDAI-1 `docs/data_governance.md`.
- **Ownership and tags:**
  - owner group `data-platform`;
  - tags `rag`, `feature-store`, `synthetic`;
  - glossary term `Customer` on the `customer_id` columns.
- **Contract:** schema checks fail the DAG before anything is published.

## Dependencies

| Depends on | Needed for |
|---|---|
| MinIO, PostgreSQL + pgvector, Kafka, Airflow (K8s), DataHub on GKE | T11–T15 |
| Feast version check (T03) | Feast repo |
| Embedding model choice (T03) | RAG DAG and `rag-mcp`; both use the same model |
| Artifact Registry and Jenkins | Images for the RAG tasks and the push job (R33, R36) |

## Implementation tasks

T16 (corpus generator), T17 (Feast repo), T18 (RAG DAG), T19 (materialize DAG), T20 (stream push job), T21 (governance).
Details are in 13.

## Technology choices

| Need | Choice | Why |
|---|---|---|
| Orchestration | Airflow (`RUBRIC REQUIREMENT` example), `KubernetesPodOperator` | Same DAG style as EDAI-1, one image per task |
| Feature store | Feast (`RUBRIC REQUIREMENT`) | — |
| Online store | PostgreSQL + pgvector | One store for features and vectors; PostgreSQL already runs; avoids a separate vector DB |
| Offline store | Parquet on MinIO | Reuses the EDAI-1 lake |
| Embeddings | Small multilingual model on CPU | No GPU contention with vLLM; Vietnamese support |
| Streaming | Spark Structured Streaming (existing DP4 code) | R12 asks to deploy the mini-coursework streaming jobs |

## Configuration requirements

- Airflow Variables (no secrets): `corpus_version`, `feat_version`, `feast_repo_image`, `embedding_model`.
- Connections and Secrets come from Vault through ESO: `edai/minio`, `edai/feast`, `edai/postgres/feast`.
- The Feast repo is packaged into one image used by Airflow tasks, the feature server, `feature-mcp`, `rag-mcp` and `ml-mcp`, so every consumer sees the same definitions.
  The image tag is pinned per release.

## Testing

| Test | Location (planned) | Technique |
|---|---|---|
| Corpus generator is deterministic for a given seed; no PII patterns | `tests/test_rag_corpus.py` | Unit, Hypothesis |
| Chunker: overlap, no empty chunk, boundary at exactly 256/257 tokens; `chunk_id` stable across runs | `tests/test_rag_chunk.py` (task code in `pipelines/rag/`, see 12) | EP/BVA, property-based idempotency (R29, R31) |
| DAG import and structure | `tests_airflow/test_dags.py` (extend the existing file) | Unit |
| `feast plan` succeeds in CI | Jenkins stage | Static |
| Materialize twice: second run writes 0 rows | Integration on GKE | Idempotency |
| Push job: a known event yields the expected online value | Integration (produce 1 event → read via `feature-mcp`) | End-to-end |

## Acceptance criteria

| Row | Criterion |
|---|---|
| R09 | One `edai_rag_pipeline` run is green in Airflow. Online chunk count equals offline count. `rag-mcp` returns relevant chunks |
| R10 | DataHub shows the lineage graph, schemas, assertion results and ownership for the RAG datasets |
| R11 | Two consecutive runs show incremental behaviour (`materialize_report.json`); an online value changes after a new snapshot |
| R12 | The push job is Running. An event sent to Kafka appears online within 2 minutes and in the offline Parquet |

## Expected evidence

Screenshots for:
- the Airflow graph and run history of both DAGs;
- DataHub lineage for the RAG datasets, assertions and owners;
- the push job pod logs plus a `feature-mcp` response before and after an event;
- MinIO offline paths.

Links to `feature_repo/`, the DAG files and `spark_jobs/stream_features_push.py`.
These go into `docs/edai2/data-platform.md` (planned, per R02).
