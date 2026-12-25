# Build context is services/ (the shared template lives in services/common):
#   docker build -f services/drift-api/Dockerfile -t edai/drift-api:dev --build-arg MODEL_VERSION=<version> services
# Based on edai/ml, so the service computes PSI with the same ml/drift.py that wrote the profile. profile.json is the
# drift/profile.json of the model version holding the alias production (jenkins/drift-fetch.sh downloads it, not
# committed), baked in like the model inside the predictor image.
ARG ML_IMAGE=edai/ml:dev
FROM ${ML_IMAGE}
USER root
COPY common /src/common
COPY drift-api /src/drift-api
RUN pip install --no-cache-dir /src/common /src/drift-api && mv /src/drift-api/profile.json /app/profile.json && rm -rf /src
USER feast
ARG MODEL_VERSION
ENV EDAI_SERVICE_NAME=drift-api EDAI_PROFILE_PATH=/app/profile.json EDAI_MODEL_VERSION=${MODEL_VERSION}
EXPOSE 8080
ENTRYPOINT ["uvicorn", "--factory", "app.main:build", "--host", "0.0.0.0", "--port", "8080"]
CMD []
