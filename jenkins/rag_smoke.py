"""Smoke test sau deploy RAG (T53): một lời gọi `rag_search_chunks` thật vào rag-mcp đang chạy, đọc index vừa ghi.

    kubectl -n mcp exec -i deploy/rag-mcp -- python - < jenkins/rag_smoke.py
Chất lượng tìm kiếm (golden recall@5) đã do task validate của DAG kiểm; ở đây chỉ kiểm đường phục vụ trả đủ kết quả hợp lệ.
In một dòng JSON; thoát mã 1 nếu sai.
"""

import json
import sys
import urllib.request

TOP_K = 5
body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {
    "name": "rag_search_chunks", "arguments": {"query": "Chính sách đổi trả hàng trong bao nhiêu ngày?", "top_k": TOP_K}}}).encode()
headers = {"Content-Type": "application/json", "Accept": "application/json, text/event-stream", "x-edai-caller": "ci-smoke"}
with urllib.request.urlopen(urllib.request.Request("http://localhost:8080/mcp", body, headers), timeout=30) as reply:
    result = json.loads(reply.read())["result"]
chunks = [] if result.get("isError") else result["structuredContent"]["chunks"]
ok = len(chunks) == TOP_K and all(c["chunk_text"].strip() and c["doc_id"] and 0 < c["score"] <= 1 for c in chunks)
print(json.dumps({"ok": ok, "hits": [[c["doc_id"], c["score"]] for c in chunks],
                  "error": result["content"][0]["text"] if result.get("isError") else None}, ensure_ascii=False))
sys.exit(0 if ok else 1)
