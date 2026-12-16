"""Các task của DAG edai_rag_pipeline (docs/plan/05 §2): mỗi task một lệnh con, chạy trong image edai/rag-tasks.

chunk        : corpus đã công bố ở s3://rag-raw/<v>/ (kiểm _READY + SHA256) -> làm sạch, chia chunk -> /data/rag/<v>/
embed        : embedding "passage:" chuẩn hóa -> s3://feast-offline/document_chunks/corpus_version=<v>/chunks.parquet
write-online : bản offline của version -> online store qua Feast; xóa chunk của các lần chạy/version cũ
validate     : số lượng, chiều vector, trùng id, offline = online, golden questions trong top-5 -> rag_report.json
emit-datahub : lineage, schema, owner, tag, glossary và assertion của các check lên DataHub (T21, governance.py)

Dùng: python -m pipelines.rag.tasks <lệnh> --corpus-version v1. Lỗi kiểm tra thì thoát mã 1 để task Airflow fail.
"""

import argparse
import hashlib
import json
import os
import re
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from psycopg import sql

import definitions as d  # repo Feast trong image (/repo): endpoint, bucket, đường dẫn nguồn, số chiều
from pipelines.rag.chunking import chunk_document
from pipelines.rag.embedding import MODEL, MODEL_ID, PASSAGE, QUERY, REVISION, encode, load as model

VERSION = re.compile(r"[a-z0-9][a-z0-9._-]{0,62}")  # giống edai_generator.rag_corpus: thành prefix S3
DOC_ID = re.compile(r"[a-z0-9][a-z0-9-]{0,99}")
RAW_BUCKET = os.environ.get("RAG_RAW_BUCKET", "rag-raw")
WORK = Path(os.environ.get("RAG_WORK_DIR", "/data/rag"))
REPO = os.environ.get("FEAST_REPO_PATH", "/repo")
GOLDEN_MIN_RECALL = 0.9
# Một schema cho mọi file của document_chunks: Dask đọc cả thư mục theo một schema (xem definitions.py).
SCHEMA = pa.schema([
    ("chunk_id", pa.string()), ("doc_id", pa.string()), ("doc_type", pa.string()), ("chunk_index", pa.int32()),
    ("chunk_text", pa.string()), ("embedding", pa.list_(pa.float32())), ("embedding_model", pa.string()),
    ("event_timestamp", pa.timestamp("us", tz="UTC")), ("created", pa.timestamp("us", tz="UTC")),
])
ONLINE_COLUMNS = ["chunk_id", "chunk_text", "doc_id", "doc_type", "embedding", "event_timestamp", "created"]


def filesystem():
    import s3fs

    return s3fs.S3FileSystem(client_kwargs={"endpoint_url": d.S3_ENDPOINT})


def offline_path(version):
    return f"{d.document_chunks_source.path.removeprefix('s3://').rstrip('/')}/corpus_version={version}/chunks.parquet"


def read_manifest(fs, version):
    """Manifest của corpus đã công bố; _READY.json phải có và trỏ đúng bản corpus đó."""
    ready = json.loads(fs.cat(f"{RAW_BUCKET}/{version}/_READY.json"))
    manifest = json.loads(fs.cat(f"{RAW_BUCKET}/{version}/manifest.json"))
    if ready["corpus_sha256"] != manifest["corpus_sha256"] or manifest["corpus_version"] != version:
        raise ValueError(f"_READY.json và manifest.json của {version} không cùng một corpus")
    return manifest


def read_verified(fs, version, entry):
    data = fs.cat(f"{RAW_BUCKET}/{version}/{entry['path']}")
    if hashlib.sha256(data).hexdigest() != entry["sha256"]:
        raise ValueError(f"{entry['path']} đã đổi sau khi công bố (SHA256 khác manifest)")
    return data


def feature_store():
    from feast import FeatureStore

    return FeatureStore(repo_path=REPO)


def online_table(store):
    """(kết nối psycopg, tên bảng online của document_chunks). Feast không có API xóa entity hay đếm dòng online."""
    import psycopg
    from feast.infra.online_stores.helpers import compute_table_id

    cfg = store.config.online_store
    conn = psycopg.connect(host=cfg.host, port=int(cfg.port), dbname=cfg.database, user=cfg.user,
                           password=cfg.password, sslmode=cfg.sslmode, autocommit=True)
    return conn, sql.Identifier(compute_table_id(store.project, store.get_feature_view("document_chunks")))


def chunk(version):
    from transformers import AutoTokenizer

    fs = filesystem()
    manifest = read_manifest(fs, version)
    tokenizer = AutoTokenizer.from_pretrained(MODEL, revision=REVISION)
    rows = []
    for entry in manifest["documents"]:
        if not DOC_ID.fullmatch(entry["doc_id"]) or entry["path"] != f"docs/{entry['doc_id']}.md":
            raise ValueError(f"Mục manifest không hợp lệ: {entry['doc_id']!r} -> {entry['path']!r}")
        text = read_verified(fs, version, entry).decode("utf-8")
        rows += chunk_document(entry["doc_id"], entry["doc_type"], text, version, tokenizer)
    # Mọi chunk của một lần chạy cùng event_timestamp: write-online dựa vào đó để xóa bản cũ.
    now = datetime.now(timezone.utc)
    table = pa.Table.from_pylist([{**r, "embedding": None, "embedding_model": None, "event_timestamp": now,
                                   "created": now} for r in rows], schema=SCHEMA)
    out = WORK / version
    out.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, out / "chunks.parquet")
    return {"documents": len(manifest["documents"]), "chunks": len(rows)}


def embed(version):
    table = pq.read_table(WORK / version / "chunks.parquet")
    vectors = encode(model(), PASSAGE, table.column("chunk_text").to_pylist())
    if vectors.shape[1] != d.EMBEDDING_DIM:
        raise ValueError(f"Model {MODEL} trả {vectors.shape[1]} chiều, Feast khai báo {d.EMBEDDING_DIM}")
    table = (table.set_column(SCHEMA.get_field_index("embedding"), SCHEMA.field("embedding"),
                              pa.array(list(vectors), type=SCHEMA.field("embedding").type))
             .set_column(SCHEMA.get_field_index("embedding_model"), SCHEMA.field("embedding_model"),
                         pa.array([MODEL_ID] * len(table), type=pa.string())))
    fs = filesystem()
    with fs.open(offline_path(version), "wb") as f:
        pq.write_table(table.cast(SCHEMA), f)
    return {"chunks": len(table), "path": f"s3://{offline_path(version)}"}


def read_offline(version):
    with filesystem().open(offline_path(version), "rb") as f:
        return pq.read_table(f)


def write_online(version):
    store = feature_store()
    df = read_offline(version).to_pandas()
    store.write_to_online_store("document_chunks", df[ONLINE_COLUMNS])
    conn, table = online_table(store)
    with conn:
        # Upsert của Feast chỉ ghi đè khi event_ts mới hơn, nên mọi dòng cũ hơn lần chạy này là chunk đã bỏ.
        deleted = conn.execute(sql.SQL("DELETE FROM {} WHERE event_ts < %s").format(table),
                               (df["event_timestamp"].min().to_pydatetime(),)).rowcount
    return {"written": len(df), "deleted_feature_rows": deleted}


def validate(version):
    fs = filesystem()
    manifest = read_manifest(fs, version)
    local = pq.read_table(WORK / version / "chunks.parquet")
    offline = read_offline(version)
    vectors = np.stack(offline.column("embedding").to_numpy(zero_copy_only=False))
    ids = offline.column("chunk_id").to_pylist()
    store = feature_store()
    conn, table = online_table(store)
    with conn:
        online_rows = conn.execute(sql.SQL("SELECT count(DISTINCT entity_key) FROM {}").format(table)).fetchone()[0]
    online = store.get_online_features(features=["document_chunks:chunk_text"],
                                       entity_rows=[{"chunk_id": i} for i in ids]).to_dict()

    golden_entry = manifest["golden_qa"]
    golden = [json.loads(line) for line in read_verified(fs, version, golden_entry).decode().splitlines()]
    queries = encode(model(), QUERY, [q["question"] for q in golden])
    misses = []
    for qa, vector in zip(golden, queries):
        hits = store.retrieve_online_documents_v2(
            features=["document_chunks:doc_id", "document_chunks:embedding"], query=vector.tolist(), top_k=5,
            distance_metric="cosine").to_dict()
        if qa["doc_id"] not in hits["doc_id"]:
            misses.append({"qa_id": qa["qa_id"], "doc_id": qa["doc_id"], "top5": hits["doc_id"]})
    recall = 1 - len(misses) / len(golden)

    checks = {
        "every_document_chunked": set(offline.column("doc_id").to_pylist()) == {e["doc_id"] for e in manifest["documents"]},
        "offline_equals_chunk_step": offline.num_rows == local.num_rows,
        "chunk_ids_unique": len(set(ids)) == len(ids),
        "no_empty_text": all(t.split("\n", 1)[-1].strip() for t in offline.column("chunk_text").to_pylist()),
        "embedding_dimension": vectors.shape[1] == d.EMBEDDING_DIM,
        "embeddings_normalized": bool(np.allclose(np.linalg.norm(vectors, axis=1), 1, atol=1e-3)),
        "online_rows_equal_offline": online_rows == offline.num_rows,
        "online_reads_back": all(t is not None for t in online["chunk_text"]),
        f"golden_recall_at_5_at_least_{GOLDEN_MIN_RECALL}": recall >= GOLDEN_MIN_RECALL,
    }
    report = {"corpus_version": version, "corpus_sha256": manifest["corpus_sha256"], "run_id": run_id(),
              "embedding_model": MODEL_ID,
              "documents": len(manifest["documents"]), "chunks": offline.num_rows, "online_rows": online_rows,
              "golden_questions": len(golden), "golden_recall_at_5": round(recall, 4), "golden_misses": misses,
              "checks": checks, "passed": all(checks.values())}
    (WORK / version / "rag_report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    return report


def run_id():
    return re.sub(r"[^A-Za-z0-9_.:+-]", "_", os.environ.get("EDAI_AIRFLOW_RUN_ID") or "manual")


def emit_datahub(version):
    """Metadata RAG + feature store lên DataHub (T21). Chạy sau validate kể cả khi validate lỗi, để assertion FAILURE
    cũng lên DataHub; DATAHUB_GMS_URL trống thì bỏ qua. Trả passed của report nên DAG vẫn fail khi validate fail."""
    report = json.loads((WORK / version / "rag_report.json").read_text(encoding="utf-8"))
    if report.get("run_id") != run_id():  # validate lần này chết trước khi ghi report: không gửi report cũ
        raise ValueError(f"rag_report.json thuộc lần chạy {report.get('run_id')!r}, không phải {run_id()!r}")
    gms = os.environ.get("DATAHUB_GMS_URL", "").strip()
    if not gms:
        return {"passed": report["passed"], "datahub": "skipped: DATAHUB_GMS_URL trống"}
    from pipelines.rag import governance

    store = feature_store()
    entities = {e.name: (e.join_key, e.value_type.name) for e in store.list_entities()}
    mcps = governance.build_mcps(store.list_feature_views(), entities, store.project, read_manifest(filesystem(), version),
                                 report, SCHEMA, RAW_BUCKET, run_id(), int(time.time() * 1000),
                                 os.environ.get("EDAI_AIRFLOW_BASE_URL", "http://localhost:8085"))
    governance.emit(mcps, gms, os.environ.get("DATAHUB_GMS_TOKEN"))
    return {"passed": report["passed"], "datahub": {"gms": gms, "emitted_aspects": len(mcps)}}


COMMANDS = {"chunk": chunk, "embed": embed, "write-online": write_online, "validate": validate,
            "emit-datahub": emit_datahub}


def version_arg(value):
    if not VERSION.fullmatch(value):
        raise argparse.ArgumentTypeError("corpus version: chữ thường, số, '.', '_' hoặc '-'")
    return value


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("command", choices=COMMANDS)
    parser.add_argument("--corpus-version", required=True, type=version_arg)
    args = parser.parse_args(argv)
    result = COMMANDS[args.command](args.corpus_version)
    print(json.dumps(result, ensure_ascii=False, default=str))
    return 0 if result.get("passed", True) else 1


if __name__ == "__main__":
    sys.exit(main())
