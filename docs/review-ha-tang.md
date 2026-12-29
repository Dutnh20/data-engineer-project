# Rà soát hạ tầng và luồng dữ liệu EDAI

Phạm vi gồm cấu hình Compose, một số manifest Helm, luồng sinh Parquet, kiểm tra DuckDB, tải lên MinIO, DP1 và phát sự kiện Kafka. Riêng healthcheck và tự khởi động lại của Airflow đã thử trong container thật; các phần khác chưa kiểm chứng khả năng phục hồi trên cụm thật.

## Rủi ro còn lại theo thứ tự ưu tiên

| Mức | Vị trí và tình huống | Hậu quả và cách kiểm chứng |
| --- | --- | --- |
| Cao | `compose.airflow.yaml` gắn Docker socket và thư mục DAG. Airflow dùng tài khoản MinIO root. | Người sửa DAG có thể điều khiển container qua Docker và tác động cả kho dữ liệu. Chỉ dùng máy lab tin cậy. Khi chia sẻ, tách runner, giới hạn quyền ghi DAG và cấp tài khoản theo bucket. Kiểm thử quyền bằng tài khoản riêng cho từng pipeline. |
| Cao | `edai_generator/storage.py` kiểm tra prefix trước khi ghi. Hai tiến trình cùng thấy prefix trống có thể cùng tải lên. | Marker và tệp có thể thuộc hai lần chạy khác nhau. Dùng prefix riêng theo run và chỉ một writer cho mỗi prefix. Thử hai lần upload song song vào bucket thử nghiệm, xác minh bằng DP1 trước khi công bố. |
| Cao | `compose.yaml` chạy một Kafka broker kiêm controller, một MinIO và lưu Kafka vô thời hạn. `--append` hoặc nhiều prefix topic vẫn tăng dung lượng. | Mất ổ đĩa có thể làm mất dữ liệu. Theo dõi riêng ổ chứa Docker volume và ổ chứa MinIO. Kiểm tra phục hồi từ bản sao và khả năng phát lại từ nguồn. Không tự rút retention vì bài lab cần replay. |
| Thấp | `compose.airflow.yaml` chạy scheduler nền cùng webserver. Airflow chỉ chờ MinIO khởi động. | Scheduler chết thì container thoát và Docker bật lại (đã thử: khỏe lại trong 60 giây). Scheduler treo mà tiến trình còn sống thì healthcheck báo `unhealthy`, nhưng phải tự `docker compose restart airflow`. MinIO khởi động chậm: chưa thử. |
| Trung bình | `edai_generator/validate.py` vẫn dùng COUNT DISTINCT toàn bảng cho một số chỉ số dù có chia khoảng khóa. | Bản 100 GB có thể tràn bộ nhớ hoặc hết dung lượng tạm. Đo RAM và dung lượng spill theo bảng. Nếu cần, chia theo chính cột DISTINCT để tránh đếm trùng giữa các khoảng. |
| Trung bình | `flink_jobs/01_baseline.sql` và các bản 02b, 02c đọc từ earliest đến latest tại thời điểm khởi động và bỏ qua lỗi parse JSON. | Job chạy trước khi producer hoàn tất có thể thiếu sự kiện. Đợi báo cáo delivery thành công, đối chiếu số bản ghi theo topic trước khi lọc và đếm riêng lỗi parse. |

## Thay đổi và phép đo

- Tách phần tính giá và thành phố dùng cho đơn hàng, lưu tỉ lệ tạo bản sao dưới dạng phân số đã rút gọn. Không thay đổi thứ tự lấy số ngẫu nhiên.
- Đo bốn vòng bằng Python 3.13.15 với cấu hình mặc định, mỗi vòng gọi `make_order` cho ID 1 đến 20.000 và `duplicate_copy_due` cho từng dòng hàng. Trung vị từ 0,529 xuống 0,299 giây. Phép đo không gồm ghi đĩa hay truyền mạng. Đo cả lệnh `generate` với 60.000 đơn, gồm ghi Parquet, bốn vòng xen kẽ: trung vị từ 2,98 xuống 2,24 giây, nhanh hơn khoảng 25%.
- Sinh lại 100.000 đơn với 5.000 khách, 1.000 sản phẩm, batch 10.000 đơn, batch dimension 1.000 và đổi schema sau đơn 50.000. Hai chỉ mục chứa SHA-256 của 41 tệp giống hệt nhau. Năm cấu hình khác (seed khác, seed âm, có `drift`, tỉ lệ trùng khác) cùng kế hoạch stream của chúng cũng cho SHA-256 giống hệt bản trước. Kết quả validate với 1 và 5 khoảng khóa khớp bản trước; ba bộ `smoke`, `ml_history`, `ml_drift` đã sinh từ trước vẫn đạt. Thử gộp hai truy vấn kiểm tra trùng không cho thấy cải thiện nên giữ hai truy vấn riêng.
- Khi upload lại, mỗi tệp khớp chỉ cần một HEAD. Tệp vừa gửi vẫn được kiểm tra kích thước, SHA-256 trong metadata và fingerprint. Việc này không xác minh lại toàn bộ nội dung từ xa.
- Trình kiểm tra tách thư mục tạm từng lần chạy và kiểm tra cả thứ tự thử thanh toán. File tạm bị tiến trình khác giữ (hay gặp trên Windows) không làm mất kết quả. Nếu trình kiểm tra bị kill giữa chừng thì phải tự xóa `_validation_tmp_*`. Báo cáo JSON dùng tệp tạm riêng, kết quả cuối vẫn do lần ghi cuối quyết định.
- Kafka tái sử dụng fingerprint và từ chối tốc độ không hữu hạn trước khi xóa topic. Hàng đợi đầy không cần giới hạn riêng: khi broker chết, `delivery.timeout.ms` (30 giây) đã báo lỗi và dừng vòng chờ (đã thử với broker không tồn tại).
- Compose gộp 8 tệp với mọi profile cho 22 service, không trùng cổng công bố. Trong container thật, tạm dừng scheduler 45 giây: kiểm tra cũ vẫn trả 0, kiểm tra mới trả 1, và trả lại 0 khi scheduler chạy tiếp.
