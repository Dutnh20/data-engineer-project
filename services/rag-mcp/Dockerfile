# Build context is services/ (the shared template lives in services/common):
#   docker build -f services/rag-mcp/Dockerfile -t edai/rag-mcp:dev services
# Based on the RAG pipeline image: same Feast repo, torch, sentence-transformers and baked-in model commit as indexing.
ARG RAG_TASKS_IMAGE=edai/rag-tasks:dev
FROM ${RAG_TASKS_IMAGE}
USER root
COPY common /src/common
COPY rag-mcp /src/rag-mcp
RUN pip install --no-cache-dir /src/common /src/rag-mcp && rm -rf /src
USER feast
ENV EDAI_SERVICE_NAME=rag-mcp
EXPOSE 8080
ENTRYPOINT ["uvicorn", "--factory", "app.main:build", "--host", "0.0.0.0", "--port", "8080"]
CMD []
