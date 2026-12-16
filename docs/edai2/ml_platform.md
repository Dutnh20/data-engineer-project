# Nền tảng ML EDAI-2 (T22–T26)

## Tóm tắt kết quả

| Task | Trạng thái | Bằng chứng |
|---|---|---|
| T22: MLflow tracking + registry trên k3d local | Xong ngày 2026-12-16 | Mục 1, [evidence/mlflow_local_v1.txt](evidence/mlflow_local_v1.txt) |
| T23: Kubeflow Pipelines standalone trên k3d local | Xong ngày 2026-12-16 | Mục 2, [evidence/kfp_local_v1.txt](evidence/kfp_local_v1.txt) |
| T24 pipeline huấn luyện (R13), T25 alias tự động (R14), T26 KServe model-in-image (R15) | Chưa làm | — |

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

## 2. T23: Kubeflow Pipelines

```bash
bash infra/local/cluster.sh ml     # MLflow + KFP; chạy lại nhiều lần được
kubectl --context k3d-edai -n kubeflow port-forward svc/ml-pipeline-ui 8080:80   # UI: http://127.0.0.1:8080
```

**Cách cài.** KFP 2.18.3 standalone (single-user, không cần Istio hay Dex), namespace `kubeflow`, nằm trong stage `ml`
của `install.sh`:

1. `kubectl apply --server-side -k github.com/kubeflow/pipelines/manifests/kustomize/cluster-scoped-resources?ref=2.18.3`:
   11 CRD (Argo Workflows, ScheduledWorkflow, Viewer, Application). Phải dùng server-side apply vì CRD
   `workflowtasksets.argoproj.io` nặng khoảng 650 KB, vượt giới hạn 256 KB của annotation khi apply thường.
2. Đợi CRD `Established`, rồi apply `env/platform-agnostic?ref=2.18.3` và đợi mọi deployment `Available`.

Không dùng `env/dev` như ghi ở T03, vì overlay đó dùng image tag `:master` và kèm `proxy-agent` chỉ chạy trên GCP
(quyết định D13 trong [infrastructure.md](infrastructure.md)). Image tools có thêm `git` để `kubectl` đọc kustomize từ
GitHub.

| Thành phần | Vai trò |
|---|---|
| `ml-pipeline` (API server), `ml-pipeline-ui` | API v2beta1 cổng 8888, UI cổng 80 |
| `workflow-controller` (Argo Workflows v4.1.7) | Chạy mỗi run thành một Workflow; mỗi bước gồm pod driver và pod executor |
| `mysql` 8.4.13 | DB của KFP: `mlpipeline`, `cachedb`, `metadb` (ML Metadata) |
| `seaweedfs` 4.54 (API S3) | Artifact và log của các bước, bucket `mlpipeline`, đường dẫn `v2/artifacts/<pipeline>/<run_id>/<bước>/...` |
| `cache-server`, `metadata-*`, `persistenceagent`, `scheduledworkflow`, `viewer-crd`, `visualizationserver` | Cache bước, ghi metadata, đồng bộ trạng thái run, lịch chạy |

Theo D12, MySQL và SeaweedFS chỉ chứa dữ liệu nội bộ của KFP. Model, metric và dataset của pipeline huấn luyện (T24)
vẫn ghi vào MLflow (mục 1).

**Kết quả nghiệm thu** ([evidence/kfp_local_v1.txt](evidence/kfp_local_v1.txt)):

| Tiêu chí T23 | Kết quả |
|---|---|
| Cài đặt | 14 deployment `Available`, mọi image đúng tag `2.18.3` (trừ MySQL, SeaweedFS, Argo, ML Metadata có version riêng do manifest chốt); tổng RAM namespace khoảng 1,3 Gi |
| Pipeline hello chạy được | Pipeline 2 bước `say_hello` → `write_message` (truyền tham số string, bước 2 ghi một artifact `Dataset`), compile và submit bằng SDK `kfp` 2.18.3 từ pod trong cluster tới `ml-pipeline.kubeflow:8888`. Run `t23-hello` `SUCCEEDED`, mọi task driver/executor `SUCCEEDED` |
| Artifact lưu đúng chỗ | SeaweedFS `mlpipeline/v2/artifacts/t23-hello/<run_id>/` có `write-message/.../out` và log executor của cả hai bước |
| UI qua port-forward | `GET /` 200; `/apis/v2beta1/healthz` báo API server và frontend `2.18.3`, `multi_user: False`; danh sách run có `t23-hello SUCCEEDED` |

**Lỗi và hiện tượng gặp khi chạy:**
- Component lightweight của KFP lấy mã nguồn hàm bằng `inspect.getsource`, nên script định nghĩa pipeline phải là file.
  Chạy `python -` từ stdin báo "could not get source code". T24 để pipeline trong file `ml/pipelines/` nên không gặp.
- Lúc 15 pod cùng khởi động và kéo image, `kubectl` từ máy host gặp 2 lần "TLS handshake timeout". Đo lại sau khi ổn
  định: 20/20 lệnh thành công. Cũng trong lúc đó `workflow-controller` restart 1 lần (Argo panic
  `listen tcp :9090: address already in use` khi bật lại metrics server), sau đó chạy ổn định.

**Chưa làm hoặc để task sau:**
- MySQL (root không mật khẩu) và SeaweedFS (khóa mặc định của manifest) giữ credential mặc định của KFP. Chúng chỉ có
  Service trong cluster, SeaweedFS có NetworkPolicy riêng của KFP. Bản cloud (T04–T06) phải thay bằng secret từ Vault
  qua overlay kustomize.
- Chưa có route Ingress cho UI KFP (T08), chưa có ServiceMonitor (T58).
- Cache bước của KFP đang bật mặc định. Pipeline huấn luyện ở T24 cần tắt cache cho bước load để luôn đọc dữ liệu mới.
- Pod của pipeline chạy trong namespace `kubeflow` (`pod-security` enforce `baseline`). Bước train ở T24 cần đặt
  request/limit RAM vì node local chỉ còn khoảng 3 Gi trống.
