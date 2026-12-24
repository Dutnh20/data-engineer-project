"""Đọc corpus RAG đã công bố ở s3://rag-raw/<v>/ (T16) và kiểm nó chưa đổi sau khi công bố. Không phụ thuộc Feast hay
model, nên cả task của DAG lẫn cổng Ragas (pipelines/rag/eval) dùng chung. `fs` là filesystem có `cat` (s3fs)."""

import hashlib
import json
import os

RAW_BUCKET = os.environ.get("RAG_RAW_BUCKET", "rag-raw")


def read_manifest(fs, version):
    """Manifest của corpus đã công bố; _READY.json phải có và trỏ đúng bản corpus đó."""
    ready = json.loads(fs.cat(f"{RAW_BUCKET}/{version}/_READY.json"))
    manifest = json.loads(fs.cat(f"{RAW_BUCKET}/{version}/manifest.json"))
    if ready["corpus_sha256"] != manifest["corpus_sha256"] or manifest["corpus_version"] != version:
        raise ValueError(f"_READY.json và manifest.json của {version} không cùng một corpus")
    return manifest


def read_verified(fs, version, entry):
    """Đọc file của manifest và kiểm SHA256; lỗi nếu file đã đổi sau khi công bố."""
    data = fs.cat(f"{RAW_BUCKET}/{version}/{entry['path']}")
    if hashlib.sha256(data).hexdigest() != entry["sha256"]:
        raise ValueError(f"{entry['path']} đã đổi sau khi công bố (SHA256 khác manifest)")
    return data


def read_golden(fs, version):
    """Bộ câu hỏi mẫu của corpus: [{qa_id, question, answer, doc_id, doc_type}]."""
    manifest = read_manifest(fs, version)
    return [json.loads(line) for line in read_verified(fs, version, manifest["golden_qa"]).decode().splitlines()]
