# Build context is services/ (the shared template lives in services/common):
#   docker build -f services/feature-mcp/Dockerfile -t edai/feature-mcp:dev services
# Based on the Feast repo image, so the service reads the same feature_store.yaml as Airflow and `feast apply`.
ARG FEATURE_REPO_IMAGE=edai/feature-repo:dev
FROM ${FEATURE_REPO_IMAGE}
USER root
COPY common /src/common
COPY feature-mcp /src/feature-mcp
RUN pip install --no-cache-dir /src/common /src/feature-mcp && rm -rf /src
USER feast
ENV EDAI_SERVICE_NAME=feature-mcp
EXPOSE 8080
ENTRYPOINT ["uvicorn", "--factory", "app.main:build", "--host", "0.0.0.0", "--port", "8080"]
CMD []
