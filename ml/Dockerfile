# Image edai-ml: mọi bước của pipeline KFP purchase-propensity-training (T24, cổng promotion T25). Build trên edai/feature-repo để dùng
# đúng Feast 0.69 và definitions.py (/repo) như feature server. Build: docker build -t edai/ml:dev ml
ARG FEATURE_REPO_IMAGE=edai/feature-repo:dev
FROM ${FEATURE_REPO_IMAGE}
USER root
# kfp cần protobuf < 7 nên pip hạ protobuf 7.x của Feast xuống 6.33; Feast 0.69 vẫn apply/đọc offline store được.
# mlflow-skinny khớp server 3.16.0 (T22); đủ cho tracking, log_input và log_model của sklearn. Flavor sklearn của
# MLflow 3.16 lưu model bằng skops (không dùng pickle), mà mlflow-skinny không kéo theo skops.
RUN pip install --no-cache-dir scikit-learn==1.10.0 mlflow-skinny==3.16.0 skops==0.16.0 kfp==2.18.3 \
    kfp-kubernetes==2.18.3
COPY training.py promotion.py /app/ml/
COPY pipelines/purchase_propensity.py /app/ml/pipelines/
# MLflow in "🏃 View run" ra stdout; khi bước lỗi, Argo chép stderr vào thông báo lỗi và MySQL utf8mb3 của KFP không
# lưu được emoji (Error 3988), nên run kẹt RUNNING mãi. Tắt dòng in đó.
ENV PYTHONPATH=/app GIT_PYTHON_REFRESH=quiet MLFLOW_SUPPRESS_PRINTING_URL_TO_STDOUT=true
USER feast
WORKDIR /app
ENTRYPOINT []
CMD ["python", "-m", "ml.pipelines.purchase_propensity", "--help"]
