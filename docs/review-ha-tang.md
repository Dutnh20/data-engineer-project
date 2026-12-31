# Rà soát hạ tầng và luồng dữ liệu EDAI

Phạm vi gồm cấu hình Compose, một số manifest Helm, luồng sinh Parquet, kiểm tra DuckDB, tải lên MinIO, DP1 và phát sự kiện Kafka. Đã thử trong container ở máy lab. Chưa kiểm chứng khả năng phục hồi trên cụm nhiều máy.

## Rủi ro còn lại theo thứ tự ưu tiên

| Mức | Vị trí và tình huống | Hậu quả và cách kiểm chứng |
| --- | --- | --- |
| Cao | `compose.airflow.yaml` gắn Docker socket và thư mục DAG. Airflow dùng tài khoản MinIO root. | Người sửa DAG có thể điều khiển container qua Docker và tác động cả kho dữ liệu. Chỉ dùng máy lab tin cậy. Khi chia sẻ, tách runner, giới hạn quyền ghi DAG và cấp tài khoản theo bucket. Kiểm thử quyền bằng tài khoản riêng cho từng pipeline. |
| Cao | `compose.yaml` chạy một Kafka broker kiêm controller, một MinIO và lưu Kafka vô thời hạn. `--append` hoặc nhiều prefix topic vẫn tăng dung lượng. | Mất ổ đĩa có thể làm mất dữ liệu. Theo dõi riêng ổ chứa Docker volume và ổ chứa MinIO. Kiểm tra phục hồi từ bản sao và khả năng phát lại từ nguồn. Không tự rút retention vì bài lab cần replay. |
| Thấp | `compose.airflow.yaml` chạy scheduler nền cùng webserver. Airflow chờ MinIO báo khỏe qua `/minio/health/ready`. | Scheduler chết thì container thoát và Docker bật lại (đã thử: khỏe lại trong 60 giây). Scheduler treo mà tiến trình còn sống thì healthcheck báo `unhealthy`, nhưng phải tự `docker compose restart airflow`. MinIO khởi động chậm 25 giây: Airflow chờ đủ rồi mới chạy (đã thử; cấu hình cũ chạy sau 1 giây, khi MinIO chưa trả lời). |
| Trung bình | `edai_generator/validate.py` đếm DISTINCT toàn bảng cho hai khóa ngoại phân bố không tuần tự là `orders.customer_id` và `order_items.product_id`. | Bản 100 GB có thể tràn bộ nhớ hoặc hết dung lượng tạm. Đo RAM và dung lượng spill theo bảng. Nếu cần, chia theo chính cột DISTINCT để tránh đếm trùng giữa các khoảng. |
| Trung bình | `flink_jobs/01_baseline.sql` và các bản 02b, 02c đọc từ earliest đến latest tại thời điểm khởi động và bỏ qua lỗi parse JSON. | Job chạy trước khi producer hoàn tất có thể thiếu sự kiện. Đợi báo cáo delivery thành công, đối chiếu số bản ghi theo topic trước khi lọc và đếm riêng lỗi parse. |

## Thay đổi và phép đo

- Tách phần tính giá và thành phố dùng cho đơn hàng, lưu tỉ lệ tạo bản sao dưới dạng phân số đã rút gọn. Không thay đổi thứ tự lấy số ngẫu nhiên.
- Đo bốn vòng bằng Python 3.13.15 với cấu hình mặc định, mỗi vòng gọi `make_order` cho ID 1 đến 20.000 và `duplicate_copy_due` cho từng dòng hàng. Trung vị từ 0,529 xuống 0,299 giây. Phép đo không gồm ghi đĩa hay truyền mạng. Đo cả lệnh `generate` với 60.000 đơn, gồm ghi Parquet, bốn vòng xen kẽ: trung vị từ 2,98 xuống 2,24 giây, nhanh hơn khoảng 25%.
- Sinh lại 100.000 đơn với 5.000 khách, 1.000 sản phẩm, batch 10.000 đơn, batch dimension 1.000 và đổi schema sau đơn 50.000. Hai chỉ mục chứa SHA-256 của 41 tệp giống hệt nhau. Năm cấu hình khác (seed khác, seed âm, có `drift`, tỉ lệ trùng khác) cùng kế hoạch stream của chúng cũng cho SHA-256 giống hệt bản trước. Kết quả validate với 1 và 5 khoảng khóa khớp bản trước; ba bộ `smoke`, `ml_history`, `ml_drift` đã sinh từ trước vẫn đạt. Thử gộp hai truy vấn kiểm tra trùng không cho thấy cải thiện nên giữ hai truy vấn riêng.
- Khi upload lại, mỗi tệp khớp chỉ cần một HEAD. Tệp vừa gửi vẫn được kiểm tra kích thước, SHA-256 trong metadata và fingerprint. Việc này không xác minh lại toàn bộ nội dung từ xa: object sai nội dung nhưng đúng kích thước và metadata vẫn được bỏ qua. DP1 tính lại SHA-256 trên nội dung đọc về nên từ chối object đó (đã thử).
- Trình kiểm tra tách thư mục tạm từng lần chạy và kiểm tra cả thứ tự thử thanh toán. File tạm bị tiến trình khác giữ (hay gặp trên Windows) không làm mất kết quả. Nếu trình kiểm tra bị kill giữa chừng thì phải tự xóa `_validation_tmp_*`. Báo cáo JSON dùng tệp tạm riêng, kết quả cuối vẫn do lần ghi cuối quyết định; trên Windows, tệp cũ đang bị chương trình khác mở thì thử lại trong khoảng 3 giây.
- Kafka tái sử dụng fingerprint và từ chối tốc độ không hữu hạn trước khi xóa topic. Hàng đợi đầy không cần giới hạn riêng: khi broker chết, `delivery.timeout.ms` (30 giây) đã báo lỗi và dừng vòng chờ (đã thử với broker không tồn tại).
- Compose gộp 8 tệp với mọi profile cho 22 service, không trùng cổng công bố. Trong container thật, tạm dừng scheduler 45 giây: kiểm tra cũ vẫn trả 0, kiểm tra mới trả 1, và trả lại 0 khi scheduler chạy tiếp.
- Container `edai-stream-push` tự bật lại mỗi khi mở Docker, kể cả khi đã dừng bằng tay, vì mã thoát 143 bị `--restart on-failure` coi là lỗi. Nay bị dừng thì thoát mã 0.

## Kiểm thử với dịch vụ thật (31/12/2026)

MinIO và Kafka tạm, tách khỏi dữ liệu thật.

| Phần | Tình huống | Kết quả |
| --- | --- | --- |
| Validator | 11 kiểu dữ liệu thanh toán sai | Bắt được cả 11; bản cũ bỏ lọt 4 (đơn hủy có thanh toán đang chờ, lần 1 đang chờ, đảo thứ tự lần thử, thừa lần thử thứ 3) |
| Validator | 6 lần chạy, từng cặp chồng nhau trên cùng một bộ dữ liệu | Đều đạt, không còn thư mục tạm |
| MinIO | Upload 63 tệp rồi upload lại | Lần 2 bỏ qua cả 63, số request HEAD từ 126 còn 63 |
| MinIO | Tệp bị cụt; upload dở dang | Chỉ tải lại đúng tệp thiếu |
| MinIO | Prefix đã có bộ dữ liệu khác | Từ chối |
| MinIO | Upload dở từ bản chưa có `_CLAIM.json`, bộ khác vào nhầm prefix rồi chủ cũ làm tiếp | Bộ khác bị từ chối và không để lại dấu giữ chỗ; chủ cũ tải nốt 4 tệp thiếu |
| Kafka | Phát 24.390 sự kiện | Đủ 24.390, header đúng ở mọi sự kiện |
| Kafka | `speed` là NaN, `max_rate` vô hạn, kèm `--fresh-topics` | Từ chối, topic còn nguyên |
| Kafka | Xóa, tạo lại topic rồi phát 8 lần liên tiếp, sau đó `--append` 3 lần | Không báo lỗi sai, đủ 25.892 tin |
| Kafka | Broker chết giữa chừng | Báo lỗi, báo cáo ghi `passed: false` cùng số đã xác nhận |

## Kiểm tra bổ sung ngày 31/12/2026

Chạy `python -X utf8 -m scripts.check_transport_race` từ thư mục gốc với Docker và các thư viện generator.

- **MinIO.** Hai bộ dữ liệu khác nhau cùng ghi vào một prefix. Chỉ một bộ giành được quyền ghi.
  Cả 9 tệp tải về khớp bộ thắng và lần chạy lại không phải tải lên tệp nào.
  Máy chủ cần hỗ trợ PUT có điều kiện `If-None-Match: *`. Tệp `_CLAIM.json` giữ dấu vân tay nguồn
  và SHA-256 của danh sách tệp ngay cả khi upload bị ngắt. Chỉ tiếp tục với cùng bộ dữ liệu.
  Dùng prefix mới khi đổi dữ liệu. DP1 vẫn chờ marker `_READY.json`.
- **Kafka.** Lần phát đầu có 838 sự kiện, sau `--append` là 1.676. Khi bắt đầu phát,
  báo cáo cũ chuyển sang trạng thái chưa hoàn thành. Đối chiếu số đã xác nhận với kế hoạch và
  mức tăng offset cuối từng topic để việc xóa bản ghi cũ không gây báo sai. Kiểm tra này có thể
  phát hiện ghi xen kẽ trên topic lab, không khóa các producer khác.
- **DuckDB.** Với `--chunks` lớn hơn 1, đếm DISTINCT theo từng khoảng khóa không giao nhau cho
  khóa chính và `payments.order_id`. Trường hợp mặc định vẫn tính thống kê khóa chính trong cùng
  truy vấn. Test kiểm tra thêm giá trị NULL trong đơn, dòng hàng và thanh toán.
  Với 800.000 đơn, `--chunks 16`: thời gian 1,8 → 2,0 giây, RAM đỉnh đều dưới 200 MB, nên bộ cỡ này chưa thấy lợi.
  Chưa đo trên bộ 100 GB.
