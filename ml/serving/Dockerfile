# Image edai/purchase-model:<version>: predictor KServe có model nằm sẵn trong image (T26, R15). Không có storage
# initializer, không tải model lúc chạy. Thư mục model/ là model MLflow của đúng version mang alias production, do
# `infra/local/cluster.sh serve` tải về trước khi build (không commit). Tag image = version trong registry MLflow.
#   docker build --build-arg MODEL_VERSION=<version> -t edai/purchase-model:<version> ml/serving
FROM python:3.12-slim
# scikit-learn, xgboost và skops trùng bản lúc huấn luyện (ml/Dockerfile): skops kiểm tra kiểu khi load.
RUN pip install --no-cache-dir kserve==0.21.0 scikit-learn==1.10.0 xgboost-cpu==3.5.0 skops==0.16.0 mlflow-skinny==3.16.0 \
    && useradd --uid 1000 --no-create-home predictor
COPY predictor.py /app/
COPY model /mnt/models
ARG MODEL_VERSION
ENV MODEL_VERSION=${MODEL_VERSION} MODEL_DIR=/mnt/models GIT_PYTHON_REFRESH=quiet \
    MLFLOW_SUPPRESS_PRINTING_URL_TO_STDOUT=true
USER 1000
WORKDIR /app
EXPOSE 8080
ENTRYPOINT ["python", "predictor.py"]
