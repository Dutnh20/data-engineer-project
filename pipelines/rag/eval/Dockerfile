# Image edai/rag-eval: cổng Ragas của RAG pipeline (T63). Build context là pipelines/:
#   docker build -f pipelines/rag/eval/Dockerfile -t edai/rag-eval:dev pipelines
# Không dựa trên rag-tasks (torch, model embedding, 3,7 GB): truy xuất đi qua rag-mcp, nên ở đây chỉ cần Ragas + MCP client.
FROM python:3.12-slim
COPY rag/eval/requirements.lock /tmp/requirements.lock
RUN pip install --no-cache-dir --root-user-action=ignore -r /tmp/requirements.lock && rm /tmp/requirements.lock
# Ragas gửi thống kê sử dụng ra ngoài nếu không tắt; Job còn bị NetworkPolicy chặn mọi đích ngoài máy.
ENV RAGAS_DO_NOT_TRACK=true PYTHONPATH=/app PYTHONDONTWRITEBYTECODE=1 PYTHONWARNINGS=ignore::DeprecationWarning
COPY __init__.py /app/pipelines/__init__.py
COPY rag/__init__.py rag/corpus.py /app/pipelines/rag/
COPY rag/eval/__init__.py rag/eval/gate.py rag/eval/ragas_eval.py rag/eval/baseline.json /app/pipelines/rag/eval/
USER 65534
ENTRYPOINT ["python", "-m", "pipelines.rag.eval.ragas_eval"]
