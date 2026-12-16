# Nền tảng ML EDAI-2 (T22–T26)

## Tóm tắt kết quả

| Task | Trạng thái | Bằng chứng |
|---|---|---|
| T22: MLflow tracking + registry trên k3d local | Xong ngày 2026-12-16 | Mục 1, [evidence/mlflow_local_v1.txt](evidence/mlflow_local_v1.txt) |
| T23 KFP, T24 pipeline huấn luyện (R13), T25 alias tự động (R14), T26 KServe model-in-image (R15) | Chưa làm | — |

## 1. T22: MLflow

```bash
bash infra/local/cluster.sh base   # một lần, T07: Vault, ESO, cert-manager, monitoring, NGINX
bash infra/local/cluster.sh ml     # MLflow; chạy lại nhiều lần được
kubectl --context k3d-edai -n ml port-forward svc/mlflow 5000:80   # UI: http://127.0.0.1:5000
```

**Kiến trúc.** Chart `community-charts/mlflow` 1.11.7 (MLflow 3.16.0, image `burakince/mlflow:3.16.0`), namespace `ml`,
values ở [infra/helm/values/mlflow.yaml](../../infra/helm/values/mlflow.yaml), cài bằng `install.sh ml`.

| Thành phần | Nơi lưu |
|---|---|
| Metadata (experiment, run, param, metric, dataset, model registry) | PostgreSQL, database `mlflow`, role `mlflow`. Chart truyền host qua biến libpq `PGHOST/PGPORT/PGDATABASE`; migration chạy bằng init container trước khi server lên |
| Artifact (model, file, dataset profile) | MinIO, bucket `mlflow`. Server chạy `--serve-artifacts`, nên artifact URI có dạng `mlflow-artifacts:/...` và client chỉ cần `MLFLOW_TRACKING_URI=http://mlflow.ml.svc.cluster.local`, không giữ khóa S3 |
| Mật khẩu DB, khóa S3 | Vault `secret/edai/mlflow` → ExternalSecret `ml/mlflow` ([infra/k8s/ml/mlflow-secret.yaml](../../infra/k8s/ml/mlflow-secret.yaml)) → Secret `mlflow` |

**Local: dùng lại Postgres và MinIO của Compose.** `cluster.sh link` nối container `feast-pg` và `minio` vào network
Docker `k3d-edai`, rồi tạo Service không selector + EndpointSlice `postgres` và `minio` trong namespace `data`, trỏ vào
IP của container trên network đó. Trên cloud, cũng hai tên Service đó sẽ là Postgres và MinIO thật trên cluster
(T11/T12), nên values không đổi.

`cluster.sh ml` làm theo thứ tự:
1. Lần đầu sinh mật khẩu DB và khóa S3 (`openssl rand`), ghi vào Vault. Các lần sau đọc lại từ Vault. Giá trị chỉ nằm
   trong biến shell và đi vào container qua stdin, không in ra.
2. Postgres: tạo role `mlflow` và database `mlflow` nếu chưa có, đặt lại mật khẩu theo Vault.
3. MinIO: tạo bucket `mlflow`, user `mlflow`, policy `mlflow-rw` chỉ cho `s3:*` trên bucket `mlflow`.
4. `install.sh ml`: apply ExternalSecret, đợi `Ready`, rồi `helm upgrade --install`.

**Kết quả nghiệm thu** ([evidence/mlflow_local_v1.txt](evidence/mlflow_local_v1.txt)):

| Tiêu chí T22 | Kết quả |
|---|---|
| Release và pod | `mlflow` revision 2 `deployed`, pod 1/1 Ready, 0 restart; RAM ổn định khoảng 550–620 Mi |
| Secret từ Vault | ExternalSecret `mlflow` `SecretSynced` |
| UI qua port-forward | `GET /health` 200, `GET /` 200, API liệt kê experiment `Default`, `t22-smoke` |
| Ghi run từ pod trong cluster, pod không có biến `AWS_*` | Param `alpha=0.5`, metric `auc=0.87`, `log_input` một DataFrame (dataset `t22_entities`, digest `df342a9a`), artifact `notes/hello.txt` tải về đúng nội dung |
| Dữ liệu nằm đúng chỗ | Postgres `mlflow`: bảng `runs` có 2 run, `datasets` có 1 dòng (hai run cùng dữ liệu dùng chung một digest); MinIO: 2 object `mlflow/1/<run_id>/artifacts/notes/hello.txt` |
| Quyền tối thiểu của khóa S3 | Khóa `mlflow` liệt kê được bucket `mlflow`; `gold` và `feast-offline` trả `AccessDenied` |

**Lỗi gặp khi chạy và cách sửa:**
- Pod bị `OOMKilled` ở limit 1536 Mi. Đo với limit tạm 4 Gi: 1864 Mi, trong đó 7 tiến trình `huey_consumer` khoảng
  226 Mi mỗi cái. MLflow 3.16 mặc định bật job runner cho GenAI scorer và periodic job. Tắt bằng
  `MLFLOW_SERVER_ENABLE_JOB_EXECUTION=false`; bài này không dùng các job đó.
- Security middleware của MLflow 3.x mặc định chỉ nhận Host là localhost và IP private, nên client gọi bằng tên Service
  sẽ bị từ chối. `MLFLOW_SERVER_ALLOWED_HOSTS` thay toàn bộ danh sách mặc định, nên liệt kê lại: tên Service (ngắn và
  đầy đủ), `localhost:*` và `127.0.0.1:*` cho port-forward, `10.*` cho probe của kubelet.
- Image MinIO không có `grep`: kiểm tra policy đã gắn hay chưa bằng `case` của shell.

**Chưa làm hoặc để task sau:**
- Model registry và alias `latest`/`production` mới chỉ có sẵn trong server, chưa có model nào. T24 đăng ký model, T25
  gắn alias tự động.
- Chưa có route Ingress cho UI; khi thêm route (T08) phải thêm host đó vào `MLFLOW_SERVER_ALLOWED_HOSTS`.
- MLflow chạy 1 replica, chưa có auth riêng (chỉ truy cập trong cluster hoặc qua port-forward).
- `docker network connect` mất khi Compose tạo lại container `feast-pg` hoặc `minio`, và IP có thể đổi. Khi đó chạy
  lại `cluster.sh link`.
- Client `mlflow` 3.18.1 chốt ở T03 cho pipeline mới hơn server 3.16.0. T24 phải kiểm lại tương thích, hoặc chốt client
  bằng đúng bản của server.
