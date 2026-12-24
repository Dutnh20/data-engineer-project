"""Nghiệm thu T37 trên hạ tầng thật: mỗi câu golden gửi qua MCP (`rag_search_chunks`) phải có tài liệu nguồn trong top-5.

Dùng (trong image edai/rag-mcp, cùng mạng với service và MinIO):
    python golden_check.py http://rag-mcp:8080/mcp s3://rag-raw/v1/golden_qa.jsonl
In một dòng JSON (recall@5, MRR, độ trễ p50/p95 mỗi lần gọi, câu trượt); thoát mã 1 nếu recall@5 < 0,9.
"""

import asyncio
import json
import os
import sys
import time

import fsspec
import httpx2
from mcp.client.session import ClientSession
from mcp.client.streamable_http import streamable_http_client

MIN_RECALL = 0.9  # cùng ngưỡng với task validate của edai_rag_pipeline


async def main(url, golden_path):
    storage = {"client_kwargs": {"endpoint_url": os.environ.get("FEAST_S3_ENDPOINT", "http://minio:9000")}}
    with fsspec.open(golden_path, "rt", encoding="utf-8", **(storage if golden_path.startswith("s3://") else {})) as f:
        golden = [json.loads(line) for line in f]
    ranks, latencies, misses = [], [], []
    async with (httpx2.AsyncClient(headers={"x-edai-caller": "golden-check"}, timeout=30) as http,
                streamable_http_client(url, http_client=http) as (read, write, *_),
                ClientSession(read, write) as session):
        await session.initialize()
        for qa in golden:
            started = time.perf_counter()
            result = await session.call_tool("rag_search_chunks", {"query": qa["question"], "top_k": 5})
            latencies.append((time.perf_counter() - started) * 1000)
            docs = [] if result.is_error else [c["doc_id"] for c in result.structured_content["chunks"]]
            rank = docs.index(qa["doc_id"]) + 1 if qa["doc_id"] in docs else None
            ranks.append(rank)
            if rank is None:
                misses.append({"qa_id": qa["qa_id"], "doc_id": qa["doc_id"], "top5": docs, "error": result.is_error})
    latencies.sort()
    recall = sum(r is not None for r in ranks) / len(golden)
    report = {"questions": len(golden), "recall_at_5": round(recall, 4),
              "recall_at_1": round(sum(r == 1 for r in ranks) / len(golden), 4),
              "mrr": round(sum(1 / r for r in ranks if r) / len(golden), 4),
              "latency_ms_p50": round(latencies[len(latencies) // 2], 1),
              "latency_ms_p95": round(latencies[int(len(latencies) * 0.95) - 1], 1),
              "misses": misses, "passed": recall >= MIN_RECALL}
    print(json.dumps(report, ensure_ascii=False))
    return report["passed"]


if __name__ == "__main__":
    sys.exit(0 if asyncio.run(main(sys.argv[1], sys.argv[2])) else 1)
