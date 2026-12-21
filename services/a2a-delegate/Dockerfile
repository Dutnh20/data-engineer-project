# Build context is services/ (the shared template lives in services/common):
#   docker build -f services/a2a-delegate/Dockerfile -t edai/a2a-delegate:dev services
FROM python:3.12-slim
RUN useradd --create-home --uid 10001 app
COPY common /src/common
RUN pip install --no-cache-dir /src/common
COPY a2a-delegate /src/a2a-delegate
RUN pip install --no-cache-dir --no-deps /src/a2a-delegate
USER app
ENV EDAI_SERVICE_NAME=a2a-delegate
EXPOSE 8080
ENTRYPOINT ["uvicorn", "--factory", "app.main:build", "--host", "0.0.0.0", "--port", "8080"]
CMD []
