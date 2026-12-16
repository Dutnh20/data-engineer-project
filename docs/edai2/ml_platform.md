# Nền tảng ML EDAI-2 (T22–T26)

## Tóm tắt kết quả

| Task | Trạng thái | Bằng chứng |
|---|---|---|
| T22: MLflow tracking + registry trên k3d local | Xong ngày 2026-12-16 | Mục 1, [evidence/mlflow_local_v1.txt](evidence/mlflow_local_v1.txt) |
| T23: Kubeflow Pipelines standalone trên k3d local | Xong ngày 2026-12-16 | Mục 2, [evidence/kfp_local_v1.txt](evidence/kfp_local_v1.txt) |
| T24: pipeline huấn luyện 5 bước trên KFP (R13), model + dataset có version trong MLflow (một phần R14) | Xong ngày 2026-12-17 | Mục 3, [evidence/kfp_training_v1.txt](evidence/kfp_training_v1.txt) |
| T25 alias tự động (R14), T26 KServe model-in-image (R15) | Chưa làm | — |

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
- ~~Client `mlflow` 3.18.1 chốt ở T03 mới hơn server 3.16.0~~: T24 chốt client `mlflow-skinny` 3.16.0, đúng bản server.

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

## 3. T24: pipeline huấn luyện `purchase-propensity-training` (R13)

```bash
bash infra/local/cluster.sh ml      # một lần: thêm user MinIO ml-training (chỉ đọc gold) + ExternalSecret
bash infra/local/cluster.sh train   # build image edai/ml, nạp vào k3d, compile + chạy pipeline từ một pod
kubectl --context k3d-edai -n kubeflow port-forward svc/ml-pipeline-ui 8080:80   # xem run graph
```

**Bài toán** (đã chốt ở [docs/plan/06](../plan/06-ml-platform-plan.md)): xác suất một khách có ít nhất một đơn
`completed` trong `(t, t + 7 ngày]`, tính từ feature 90 ngày của feature service `purchase_model_v1`. `ml-mcp` (T38)
đọc online đúng feature service này, nên feature lúc dự đoán trùng với lúc huấn luyện.

**Dữ liệu.** Bộ smoke (`feat_v4`: 2 000 khách × 3 snapshot) quá ngắn để có nhãn 7 ngày. Pipeline dùng profile
`ml_history` (`ml_gold_v1`: 20 000 khách, khoảng 347 ngày đơn hàng). Job feature DP3 có thêm tham số
`--snapshot-step-days` (DAG: `feat_snapshot_step_days`, mặc định 1 nên hành vi cũ giữ nguyên). `ml_feat_v1` được dựng bằng
DAG `edai_dp3_feature_table` với 36 snapshot cách 7 ngày (2025-04-14 → 2025-12-15, 720 000 dòng). Cách tuần thay vì
hằng ngày vì các ngày liền nhau gần như trùng thông tin, mà số dòng lại gấp 7.

**Các bước** ([ml/pipelines/purchase_propensity.py](../../ml/pipelines/purchase_propensity.py), YAML đã compile:
[purchase_propensity.yaml](../../ml/pipelines/purchase_propensity.yaml)). Logic nằm ở
[ml/training.py](../../ml/training.py); component KFP chỉ gọi vào đó. Mọi bước chạy image `edai/ml`
([ml/Dockerfile](../../ml/Dockerfile)), build trên `edai/feature-repo` nên dùng đúng Feast 0.69 và `definitions.py`.

| Bước | Làm gì | Ra |
|---|---|---|
| `load-data` | Lấy `(customer_id, event_timestamp)` của `ml_feat_v1`, gắn nhãn từ `fact_orders` (Gold mà DP3 dùng), rồi `get_historical_features(feature_service=purchase_model_v1)` từ Feast offline store (Dask đọc Parquet trên MinIO) | Training frame (Parquet), metadata gồm digest |
| `split-data` | Chia theo thời gian khoảng 70/15/15 số snapshot. Một dòng chỉ ở lại tập của nó nếu cửa sổ nhãn 7 ngày kết thúc trước mốc đầu của tập sau | train / validation / test |
| `train-model` | `HistGradientBoostingClassifier` (`random_state=0`), NaN là "chưa có đơn" nên giữ nguyên | Model (joblib), metric validation trên UI KFP |
| `evaluate-model` | ROC-AUC, PR-AUC, log-loss trên test, so với baseline luôn đoán tỉ lệ dương của tập train | Metric test |
| `register-model` | MLflow run: tag (`kfp_run_id`, `feat_version`, `gold_version`), params, metric, `log_input` dataset kèm digest, file snapshot `dataset/training_frame.parquet`, model + signature, tạo version mới của `purchase-propensity` | Số version |

Các quyết định khi cài đặt:
- **Nhãn:** đơn đúng tại `t` không tính (thông tin đã biết lúc dự đoán); đơn đúng tại `t + 7 ngày` có tính. Dòng có
  `t + 7 ngày` vượt quá đơn cuối cùng trong dữ liệu bị bỏ, không gán 0 (2 snapshot cuối, 40 000 dòng).
- **Registry tạm:** bước load `apply` định nghĩa Feast vào một registry file tạm, với nguồn trỏ vào `feat_version` của
  pipeline. Registry SQL dùng chung (online store, `ml-mcp`) không đổi: vẫn trỏ `feat_v4` sau khi chạy.
- **Join point-in-time từng snapshot một:** Dask ghép mỗi dòng entity với mọi dòng feature cùng khách, nên một lần gọi
  cho cả 34 snapshot sẽ tạo 34² dòng mỗi khách. Scheduler `synchronous`: xem mục lỗi bên dưới.
- **Secret:** chỉ bước load cần S3, qua `kfp-kubernetes` `use_secret_as_env` từ Secret `ml-training` (ExternalSecret,
  Vault `secret/edai/ml-training`). Khóa này đọc được `gold`, không ghi được, không đọc được `mlflow`, `feast-offline`.
  Bước register chỉ cần `MLFLOW_TRACKING_URI`, vì artifact đi qua proxy của server MLflow.
- **Không cài gì lúc chạy:** `kfp` có sẵn trong image (`install_kfp_package=False`), pod không cần Internet.
- **Cache KFP tắt khi submit:** image giữ tag `edai/ml:dev` khi code đổi, nên cache sẽ trả output cũ.
- **Lưu model bằng skops:** flavor sklearn của MLflow 3.16 lưu bằng skops thay pickle. skops chặn `TreePredictor` của
  HistGradientBoosting vì chỉ số node không được kiểm biên. File do chính pipeline ghi vào MLflow nội bộ, nên chỉ tin
  đúng một kiểu đó; `MLmodel` ghi lại để predictor ở T26 load được.

**Kết quả nghiệm thu** ([evidence/kfp_training_v1.txt](evidence/kfp_training_v1.txt)):

| Tiêu chí | Kết quả |
|---|---|
| Run KFP ≥ 4 bước load / split / train / evaluate (R13) | Run `bf2c5ac6` `SUCCEEDED`, 5 bước: load 439 s, split 16 s, train 14 s, evaluate 12 s, register 36 s |
| Dữ liệu | 680 000 dòng (20 000 khách × 34 snapshot), tỉ lệ dương 14,6 %. Train 460 000 dòng (2025-04-14 → 09-15), validation 100 000 (09-22 → 10-20), test 120 000 (10-27 → 12-01) |
| Chất lượng trên test | ROC-AUC 0,696, PR-AUC 0,304 (tỉ lệ dương 0,146), log-loss 0,371 so với baseline 0,416 |
| Model và data có version trong MLflow | `purchase-propensity` version 1 `READY`. Run `kfp-bf2c5ac6` có dataset `purchase_model_v1@ml_feat_v1` (nguồn S3 của DP3, digest `ff67e898798d7775`) và file `dataset/training_frame.parquet`; digest tính lại từ file đó khớp. Signature đủ 5 feature, `feature_names_in_` đúng thứ tự `ml-mcp` gửi; load lại model được |
| Test | `ml/tests/test_training.py` 13 ca: biên cửa sổ nhãn (BVA), bỏ dòng chưa quan sát đủ, khoảng cách giữa các tập, train/evaluate với NaN, digest. `tests_spark/test_features.py` thêm `test_snapshot_times` (8/8). Test DAG Airflow qua |

Kết quả này đến từ một bộ dữ liệu tổng hợp. Hành vi mua được sinh theo nhóm ID khách, nên AUC 0,70 chỉ cho thấy pipeline
hoạt động đúng, không phải giá trị kinh doanh.

**Lỗi gặp khi chạy và cách sửa:**
- Lần 1: bước register lỗi `No module named 'skops'`, vì `mlflow-skinny` không kéo theo skops. Đã thêm `skops==0.16.0` và
  `skops_trusted_types`.
- Run lần 1 kẹt `RUNNING` trên UI KFP dù Argo đã `Failed`. Khi bước lỗi, Argo chép stderr vào thông báo, trong đó có dòng
  "🏃 View run" của MLflow. Bảng MySQL của KFP dùng `utf8mb3`, không lưu được emoji (`Error 3988`), nên persistence
  agent thử lại mãi. Đã xóa bản ghi run đó qua API (MLflow vẫn giữ run `kfp-36467a0c` `FAILED`). Image đặt
  `MLFLOW_SUPPRESS_PRINTING_URL_TO_STDOUT=true`.
- Lần 2: bước load lỗi giữa chừng, Dask báo không thấy file Parquet. Log MinIO cùng giây ghi `ListObjectsV2(bucket=gold)`
  → `cannot allocate memory`: Docker VM hết RAM. Đo trên 3 snapshot: Dask đa luồng có đỉnh RAM tăng dần 1072 → 1579 MiB,
  13–16 s mỗi lần và chiếm khoảng 7 core; `synchronous` đứng yên ở 903 MiB, khoảng 12,5 s mỗi lần. Đã chuyển sang
  `synchronous` và hạ limit bước load từ 3 Gi xuống 2 Gi. Bước load giảm từ khoảng 20 phút (lần 1, ước tính
  từ mốc log 17:02 → ~17:21 vì Argo đã xóa workflow) xuống 7,3 phút.

**Chưa làm hoặc để task sau:**
- Alias `latest` / `production` và cổng so AUC thuộc T25; version 1 hiện chưa có alias.
- Online store vẫn phục vụ `feat_v4` (bộ smoke 2 000 khách), trong khi model học trên `ml_feat_v1`. Feature cùng nghĩa
  nên dự đoán vẫn hợp lệ, nhưng khi làm T26 nên materialize `ml_feat_v1` để online và training cùng tập khách.
- Ảnh chụp run graph (R13) và trang MLflow cần người dùng chụp qua port-forward.
- Jenkins chưa compile/submit pipeline (T52–T56). Image `edai/ml` đang build tay qua `cluster.sh train`.
- Cloud: image phải push lên registry và đổi `EDAI_ML_IMAGE` trước khi compile.
