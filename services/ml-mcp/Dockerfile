# Build context is services/ (the shared template lives in services/common):
#   docker build -f services/ml-mcp/Dockerfile -t edai/ml-mcp:dev services
# Based on the Feast repo image, so the service reads the same feature_store.yaml and feature services as training.
ARG FEATURE_REPO_IMAGE=edai/feature-repo:dev
FROM ${FEATURE_REPO_IMAGE}
USER root
COPY common /src/common
COPY ml-mcp /src/ml-mcp
RUN pip install --no-cache-dir /src/common /src/ml-mcp && rm -rf /src
USER feast
ENV EDAI_SERVICE_NAME=ml-mcp
EXPOSE 8080
ENTRYPOINT ["uvicorn", "--factory", "app.main:build", "--host", "0.0.0.0", "--port", "8080"]
CMD []
