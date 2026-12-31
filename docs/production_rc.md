# edAI — Kiểm tra ứng viên phát hành ngày 31/12/2026

**Quyết định hiện tại là chưa triển khai lên production.** Bản này đã kiểm thử luồng dữ liệu, phân quyền
và phục hồi trong Docker trên một máy. Xem [kết quả kiểm thử](../evidence/production_rc.json).
Các bước dưới đây chạy từ thư mục gốc. Dùng máy kiểm thử có Docker, Python và uv, chỉ một lần build
cùng lúc vì các lệnh dùng chung tag cục bộ. Không trỏ Docker CLI tới daemon production.

## Kết quả trên máy lab

| Phép kiểm tra | Kết quả |
|---|---|
| Python, Spark, Feast, RAG | 167 + 39 + 27 + 20 bài đạt, thêm 5 kiểm tra con |
| Airflow | 13 bài đạt ở cả chế độ lab và scoped |
| Helm | 5 service render thành công, 5 cấu hình sai bị từ chối |
| Sinh mới ml_history | 200.000 đơn trong 6,07 giây, 41 phép kiểm tra gồm checksum đạt trong 0,60 giây |
| Khôi phục MinIO | Validate lại feature thành công sau restart |
| Kafka | 97.688 sự kiện mỗi lượt, tổng 195.376. Cả 6 partition đủ ISR sau 4,99 giây tính từ lúc gọi khởi động lại broker |
| Bộ 100 GB | Đã dừng ở bước kiểm tra dung lượng với 47,7 GB trống trên ổ D |

## Kiểm tra trước khi triển khai

Mỗi lệnh phải thoát với mã 0. Các lệnh thử tạo mạng nội bộ riêng và dọn tài nguyên mang nhãn
`edai.check` của đúng phiên. Dùng image Silo và Kafka cùng phiên bản với Compose. Tải trước hai image
nếu máy chưa có chúng.

```powershell
docker build -t edai/rc-generator:local .
docker build -t edai/rc-spark:local -f infra/spark/Dockerfile .
docker compose -f compose.yaml -f compose.airflow.yaml config --quiet
uvx pip-audit --no-deps --disable-pip -r requirements.lock
uvx pip-audit --no-deps --disable-pip -r infra/spark/requirements.lock
uv run --python 3.13 --with-requirements requirements.lock --with pytest --with hypothesis --with acryl-datahub==1.9.0.3 --with pyyaml python -m pytest tests -q --ignore=tests/test_rag_governance.py
python -m scripts.verify_batch
python -m scripts.verify_kafka_ha
docker run --rm --network none -v "${PWD}/helm:/app/helm:ro" -v "${PWD}/scripts:/app/scripts:ro" -w /app --entrypoint sh alpine/helm:3.22.2 scripts/check_serving.sh
python -X utf8 scripts/check_docs.py
```

- `verify_batch` sinh 12.000 đơn, kiểm tra checksum, tải lên Silo và chạy các bước DP1, Silver,
  Gold và feature trực tiếp. Mỗi zone được xác minh bằng tài khoản đọc. Cả ghi vào Bronze
  và liệt kê bucket nguồn bằng tài khoản này đều phải bị từ chối với mã 403. Sau khi khởi động
  lại Silo, chạy lại feature và xác minh lần nữa. Đây là thử khởi động lại cùng ổ lưu trữ.
- `verify_kafka_ha` phát một lịch 12.000 đơn trên 3 broker, dừng một broker, chờ cụm ổn định,
  phát thêm cùng lịch, khởi động lại broker rồi chờ 6 partition có đủ 3 bản sao trong ISR.
  Kiểm tra dựa vào số xác nhận và mức tăng offset cuối trên topic riêng. Hai lần phát cố ý
  có cùng event ID. Thời gian đo không bao gồm lúc bầu leader và không chứng minh xử lý đúng
  một lần ở consumer. Cụm thử dùng PLAINTEXT trong mạng Docker nội bộ, không mở cổng host.
- `pip-audit` chỉ kiểm tra các phiên bản ghi trong hai lockfile. Cần quét cả image hệ điều hành,
  JAR và các dịch vụ khác trên registry trước khi phát hành. Chạy các job CI cho RAG, Feast,
  Spark và các dịch vụ liên quan trên đúng commit. Job `unit-tests` đã thêm kiểm tra Helm.

## Phân quyền dữ liệu

Tạo trước các bucket `source-department`, `bronze`, `silver`, `gold`. In policy bằng
`python -m scripts.storage_policy bronze-job` và thay đối số theo bảng. Cấp từng policy cho một
danh tính riêng. Giữ bí mật trong backend quản lý secret của Airflow. Mỗi connection có login,
password và extra chứa `endpoint_url` qua HTTPS với CA tin cậy.

| Tác vụ | Policy | Connection |
|---|---|---|
| Tải lên nguồn | publisher | riêng của generator |
| DP1 | bronze-job | edai_minio_bronze |
| DP2 Silver | silver-job | edai_minio_silver |
| DP2 Gold | gold-job | edai_minio_gold |
| DP3 | feat-job | edai_minio_feat |
| Validate | validator | edai_minio_validator |

Bật `EDAI_BATCH_S3_MODE=scoped` cho scheduler và worker sau khi cấp đủ connection. Thiếu connection
thì bước tương ứng phải dừng. Kiểm thử thêm một lần bằng đúng secret staging. Tài khoản Gold
bị cấm ghi và xóa dưới `gold/_features/`. Tài khoản feature chỉ ghi trong prefix này. Các policy
vẫn cho phép ghi ở nhiều version của cùng zone. Bật versioning và sao lưu riêng trước khi dùng dữ liệu thật.

Compose mặc định là lab. DAG ngoài DP1–DP3 vẫn dùng connection chung. Compose còn dùng Docker socket
và nạp connection quản trị. Không dùng cấu hình đó trên máy chia sẻ. Khi triển khai cần runner riêng,
cô lập quyền điều khiển Docker và bỏ thông tin quản trị khỏi môi trường DAG.

## Kafka và Kubernetes

- Với `python -m edai_generator produce --out <run> --bootstrap <brokers> --ha`, topic mới có 3 bản sao
  và `min.insync.replicas=2`. Producer kiểm tra cấu hình kể cả với topic có sẵn, yêu cầu quyền
  DescribeConfigs, từ chối xóa topic và chờ metadata ổn định trong giới hạn số lần thử.
  Nếu topic cũ chỉ có một bản sao, phải di chuyển bản sao rồi kiểm tra ISR trước khi phát.
  Dùng một producer theo lịch trên mỗi nhóm topic. Không mở broker lab ra mạng ngoài.
  Cần xác thực, TLS và ACL phù hợp ở client và broker trước khi nối cụm thật.
- Bật `production.enabled=true` trên chart `helm/mcp-server` với file values từng service và tag riêng
  cho bản phát hành. Dùng registry không cho ghi đè tag. Kiểm tra pool `serving` có ít nhất hai node đủ
  tài nguyên, hỗ trợ `minDomains` và `matchLabelKeys`. Controller KEDA và secret tương ứng phải sẵn sàng.
  Hai replica tối thiểu được phân bố theo hostname cho từng revision. Giữ một PodDisruptionBudget duy nhất.
- Với feature-mcp, rag-mcp và ml-mcp, đặt `feast.sslmode=verify-full`, `feast.host` trùng tên trong
  chứng chỉ và `production.postgresCASecret` trỏ tới Secret có khóa `ca.crt`. Kiểm tra đọc dữ liệu thật
  trên staging và xác nhận kết nối bị từ chối khi CA sai. Cả hai kiểm tra đều cần thiết ngoài render Helm.

## Điều kiện để chuyển sang production

1. Chạy lại bộ 100 GB trên volume đủ dung lượng bằng
   `uv run --python 3.13 --with-requirements requirements.lock python -m scripts.benchmark_full output/full_100gb_rc`.
   Lệnh dùng thư mục mới, mặc định dự trù 50 GB cho spill và chi phí phụ dựa trên
   [lần đo trước](large_data.md). Kiểm tra manifest, thời gian, fingerprint và báo cáo checksum.
   Giữ bộ cũ riêng vì nâng cấp PyArrow có thể thay đổi nội dung nhị phân Parquet.
2. Chạy Jenkins trên commit được duyệt. Kiểm tra lại chuỗi DAG, DataHub, Feast, bản model, API và
   luồng RAG với tài khoản staging. Thử lỗi CA, thiếu quyền và sai phiên bản để xác minh cơ chế chặn.
3. Đo tải kéo dài với phân bố truy vấn thật, p95, p99, tỷ lệ lỗi và consumer lag. Chốt ngưỡng cùng
   đội vận hành trước khi canary. Thử mất node khi đang có tải trên cụm nhiều máy. Khôi phục bản sao
   S3 và PostgreSQL vào môi trường độc lập rồi đối chiếu checksum, thời gian và mức mất dữ liệu.
4. Lưu revision Helm, digest image và version dữ liệu trước cập nhật. Dừng canary nếu checksum khác,
   có quyền ngoài dự kiến, mất quorum hoặc vi phạm ngưỡng đã chốt. Hoàn tác dịch vụ bằng
   `helm rollback <release> <revision> -n <namespace> --wait`, phục hồi tham chiếu snapshot tốt gần nhất
   rồi kiểm tra lại readiness, truy vấn mẫu và độ trễ. Giữ nguyên topic cùng marker để điều tra.
   Sau khi nâng cấp producer, giữ cấu hình replication của broker khi rollback, không xóa topic.
