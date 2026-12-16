# Image edai-feature-repo: `feast apply` (Job), `feast materialize-incremental` (Airflow) và `feast serve` (feature server).
FROM python:3.12-slim
RUN pip install --no-cache-dir "feast[postgres]==0.69.0" "s3fs>=2024.6" \
 && useradd --create-home --uid 10001 feast
WORKDIR /repo
COPY --chown=feast:feast feature_store.yaml definitions.py init_offline.py materialize.py .feastignore ./
USER feast
ENTRYPOINT ["feast"]
CMD ["serve", "--host", "0.0.0.0", "--port", "6566"]
