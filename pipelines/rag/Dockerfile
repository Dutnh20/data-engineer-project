# Image edai/rag-tasks: các task của DAG edai_rag_pipeline. Build context là pipelines/:
#   docker build -f pipelines/rag/Dockerfile -t edai/rag-tasks:dev pipelines
# Dựa trên image repo Feast, nên task dùng đúng feature_store.yaml + definitions.py như feast apply và feature-mcp.
ARG FEATURE_REPO_IMAGE=edai/feature-repo:dev
FROM ${FEATURE_REPO_IMAGE}
USER root
# torch bản CPU: không kéo thư viện CUDA (vài GB) vì embedding chạy trên CPU của node Airflow.
RUN pip install --no-cache-dir --index-url https://download.pytorch.org/whl/cpu torch==2.15.0 \
 && pip install --no-cache-dir sentence-transformers==6.3.0
# Model nằm sẵn trong image: task không cần mạng, mọi lần chạy dùng đúng một bản model (commit Hugging Face).
ARG EMBEDDING_REVISION=614241f622f53c4eeff9890bdc4f31cfecc418b3
ENV HF_HOME=/opt/hf EMBEDDING_REVISION=${EMBEDDING_REVISION}
RUN python -c "from sentence_transformers import SentenceTransformer as S; S('intfloat/multilingual-e5-small', revision='${EMBEDDING_REVISION}')" \
 && chmod -R a+rX /opt/hf
# SDK DataHub cho task emit_datahub (T21), cùng bản với EDAI-1 (infra/spark/requirements.lock).
RUN pip install --no-cache-dir acryl-datahub==1.9.0.3
ENV HF_HUB_OFFLINE=1 PYTHONPATH=/app:/repo
COPY --chown=feast:feast __init__.py /app/pipelines/__init__.py
COPY --chown=feast:feast rag/*.py /app/pipelines/rag/
USER feast
ENTRYPOINT ["python", "-m", "pipelines.rag.tasks"]
