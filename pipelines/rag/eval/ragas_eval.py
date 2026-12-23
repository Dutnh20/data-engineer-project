"""Cổng chất lượng RAG bằng Ragas (T63, R56): Job rag-eval (namespace ci), Jenkins chạy sau khi DAG ghi index mới.

Với mỗi câu golden của corpus: lấy top-5 chunk qua MCP gateway (`rag_search_chunks`, như agent), sinh câu trả lời qua LLM
gateway (`edai-chat`), rồi Ragas chấm faithfulness và context recall, giám khảo là chính model đó (không gửi dữ liệu
ra ngoài). Context precision không chấm: nó gọi giám khảo một lần cho mỗi chunk, làm cổng chậm gấp đôi mà không được gác. So trung bình với baseline.json (gate.py); trượt thì thoát mã 1 để Jenkins rollback.

    python -m pipelines.rag.eval.ragas_eval --corpus-version v1
Env: S3_ENDPOINT_URL, AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY (user MinIO rag-eval, chỉ đọc rag-raw), LLM_API_KEY (client
`ragas` của LLM gateway), MCP_API_KEY (danh tính `rag-eval` của MCP gateway, chỉ gọi được rag_search_chunks). Khoá không in ra.
"""

import argparse
import asyncio
import json
import os
import sys
import time
from contextlib import asynccontextmanager
from pathlib import Path

from pipelines.rag.corpus import read_golden
from pipelines.rag.eval.gate import check, mean

LLM_URL = os.environ.get("LLM_GATEWAY_URL", "http://agentgateway-proxy.agentgateway-system.svc.cluster.local/v1")
MCP_URL = os.environ.get("MCP_GATEWAY_URL", "http://agentgateway-mcp.agentgateway-system.svc.cluster.local/mcp")
MODEL = "edai-chat"
TOP_K = 5
METRICS = ("faithfulness", "context_recall")
SYSTEM = ("Bạn là trợ lý chăm sóc khách hàng của cửa hàng. Trả lời ngắn gọn bằng tiếng Việt, chỉ dựa trên ngữ cảnh được "
          "cung cấp. Nếu ngữ cảnh không có thông tin thì nói là không có thông tin.")
BASELINE = Path(__file__).with_name("baseline.json")


@asynccontextmanager
async def mcp_search(url, key):
    """Hàm search(câu hỏi) -> [chunk_text] dùng một phiên MCP qua gateway, như agent kết nối."""
    import httpx2
    from mcp.client.session import ClientSession
    from mcp.client.streamable_http import streamable_http_client

    async with (
        httpx2.AsyncClient(headers={"Authorization": f"Bearer {key}"}, timeout=60) as http,
        streamable_http_client(url, http_client=http) as streams,
        ClientSession(streams[0], streams[1]) as session,
    ):
        await session.initialize()

        async def search(query):
            result = await session.call_tool("rag_search_chunks", {"query": query, "top_k": TOP_K})
            if result.is_error:
                raise RuntimeError(f"rag_search_chunks: {result.content[0].text[:200]}")
            return [c["chunk_text"] for c in result.structured_content["chunks"]]

        yield search


def judge_and_metrics():
    """Client LLM qua gateway và hai metric Ragas dùng chính model đó làm giám khảo."""
    from openai import AsyncOpenAI
    from ragas.llms import llm_factory
    from ragas.metrics.collections import ContextRecall, Faithfulness

    client = AsyncOpenAI(base_url=LLM_URL, api_key=os.environ["LLM_API_KEY"], timeout=120, max_retries=3)
    judge = llm_factory(MODEL, client=client, temperature=0, max_tokens=2048)
    return client, {"faithfulness": Faithfulness(llm=judge), "context_recall": ContextRecall(llm=judge)}


async def score(qa, contexts, client, metrics):
    """Một dòng kết quả: câu trả lời sinh từ contexts và điểm từng metric."""
    reply = await client.chat.completions.create(model=MODEL, temperature=0, max_tokens=256, messages=[
        {"role": "system", "content": SYSTEM},
        {"role": "user", "content": "Ngữ cảnh:\n\n" + "\n\n---\n\n".join(contexts) + f"\n\nCâu hỏi: {qa['question']}"}])
    answer = (reply.choices[0].message.content or "").strip()
    q, ref = qa["question"], qa["answer"]
    results = await asyncio.gather(
        metrics["faithfulness"].ascore(user_input=q, response=answer, retrieved_contexts=contexts),
        metrics["context_recall"].ascore(user_input=q, retrieved_contexts=contexts, reference=ref))
    return {"answer": answer, **{name: float(r.value) for name, r in zip(METRICS, results)}}


async def evaluate(golden, search, client, metrics, concurrency):
    """[dòng kết quả theo câu]; câu lỗi (gateway, giám khảo không trả đúng định dạng...) có "error" thay cho điểm."""
    gate = asyncio.Semaphore(concurrency)

    async def one(qa):
        async with gate:
            row = {"qa_id": qa["qa_id"], "doc_type": qa["doc_type"]}
            try:
                row |= await score(qa, await search(qa["question"]), client, metrics)
            except Exception as exc:
                row["error"] = f"{type(exc).__name__}: {str(exc)[:200]}"
            return row

    return await asyncio.gather(*(one(qa) for qa in golden))


def summarize(rows, baseline):
    """Điểm trung bình, số câu lỗi và kết quả cổng so với baseline."""
    scores = {name: mean([r.get(name) for r in rows]) for name in METRICS}
    errors = sum("error" in r for r in rows)
    return {"questions": len(rows), "errors": errors,
            "scores": {k: None if v is None else round(v, 4) for k, v in scores.items()},
            "gate": check(scores, baseline, errors, len(rows))}


async def run(args):
    """Chấm bộ golden của corpus version qua MCP gateway và LLM gateway."""
    import s3fs

    fs = s3fs.S3FileSystem(client_kwargs={"endpoint_url": os.environ["S3_ENDPOINT_URL"]})
    golden = read_golden(fs, args.corpus_version)[:args.limit]
    client, metrics = judge_and_metrics()
    async with mcp_search(MCP_URL, os.environ["MCP_API_KEY"]) as search:
        return await evaluate(golden, search, client, metrics, args.concurrency)


def main(argv=None):
    """CLI: in từng câu và bản tổng kết JSON, thoát 1 nếu cổng trượt."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--corpus-version", required=True)
    parser.add_argument("--limit", type=int, help="chỉ chấm N câu đầu (thử tay; cổng thật chấm cả bộ)")
    parser.add_argument("--concurrency", type=int, default=16)
    args = parser.parse_args(argv)
    baseline = json.loads(BASELINE.read_text(encoding="utf-8"))
    start = time.monotonic()
    rows = asyncio.run(run(args))
    for row in rows:
        print(json.dumps({**row, "answer": row.get("answer", "")[:100]}, ensure_ascii=False))
    report = {"corpus_version": args.corpus_version, **summarize(rows, baseline),
              "seconds": round(time.monotonic() - start, 1), "baseline": baseline}
    print(json.dumps(report, ensure_ascii=False))
    return 0 if report["gate"]["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
