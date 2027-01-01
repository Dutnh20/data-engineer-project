# Kiểm tra edAI ngày 01/01/2027

## Dữ liệu và phục vụ

- [Jenkins DP3 #3](evidence/jenkins_dp3_3.png) kiểm tra pipeline ở commit `f2fbd38`. Các phiên bản tạm của CI đã được thu dọn.
- [Kết quả đối chiếu](evidence/feast_parity.json) dùng bản đang phục vụ `feat_v5` của DP3. Đường dẫn trong registry trùng với marker công bố. Cả 5 feature của 2.000 khách đều khớp ở snapshot 02/01/2025, tổng cộng 10.000 giá trị. Phép kiểm này không chứng minh lần chạy tạm `kt_0101` đã được đưa vào phục vụ.
- [Jenkins data-agent #16](evidence/jenkins_data-agent_16.png) trên `c2255fc` đạt 5/5 hội thoại, đúng công cụ và câu trả lời. Khách 7 có 23 đơn trong 90 ngày. Bản sửa cho phép chờ 2 giây khi thiếu cache. Bản tiếp theo chỉ áp dụng thời gian chờ này cho yêu cầu đầu hoặc sau ít nhất 30 giây không có yêu cầu. Khi đã có cache, thời gian chờ giữ ở 0,5 giây.
- [Bốn job agent và stream-features](evidence/jenkins_final_v1.txt) chạy lại trên `bdbe998` đều đạt. Mục cuối của file ghi cả hai build trượt vì máy thiếu RAM và cách xử lý.

Chạy lại đối chiếu trong Bash ở thư mục gốc. Lệnh chỉ đọc marker, Parquet và kho online.

```bash
docker compose -f compose.yaml -f compose.feast.yaml run --rm --no-deps -T --entrypoint python feast-server - feat_v5 < feature_repo/verify_snapshot.py
```

## API dự đoán

[Ảnh kết quả Locust](evidence/locust_prediction.png) và [báo cáo HTML](evidence/locust_prediction.html) ghi nhận 285 yêu cầu HTTPS, 0 lỗi, trung vị 13 ms, p95 48 ms, 4,8 yêu cầu/giây. Có 3 yêu cầu chậm hơn 300 ms. Thử nghiệm dùng 5 người dùng, tăng 1 người/giây trong bài chạy 60 giây. Đây là kết quả trên cụm local ở tải thấp. Lần đầu trong lúc Jenkins rollback có 3 lỗi HTTP 503 trên 238 yêu cầu và p95 820 ms. Hai lần đo chạy khi `ml-mcp` chờ Feast tối đa 0,5 giây, cũng là giá trị hiện tại.

Đặt `EDAI_API_PASSWORD` từ Vault trong môi trường tiến trình. Script dùng CA local và Basic Auth, kiểm tra mã khách, xác suất và phiên bản mô hình. Chạy ở chế độ một tiến trình để đếm độ trễ gốc. Ngưỡng đạt là tối đa 5% yêu cầu vượt 300 ms và tối đa 1% lỗi. Không có yêu cầu cũng trượt.

```bash
locust -f loadtest/locust_prediction.py --headless -u 5 -r 1 -t 60s --only-summary \
  --host https://api.edai.localhost --html output/locust_prediction.html
```

## Streaming

Profile `stream-split` tạo hai job Spark độc lập. `stream-online` gửi đến Feast online, `stream-offline` ghi lịch sử. Mỗi job đọc Kafka và duy trì cửa sổ riêng nên cần thêm RAM. Profile `stream` và Jenkins `stream-features` giữ chế độ ghi chung cho máy nhỏ. Chỉ chạy một chế độ tại một thời điểm.

1. Dừng producer và job ghi chung, kể cả container `edai-stream-push` do Jenkins quản lý. Tạm dừng triển khai tự động trong khi chuyển. Xác nhận không còn writer và bộ đếm batch đã ổn định.
2. Kiểm kê checkpoint với lệnh dưới. Trên máy kiểm thử có 162 object, tổng cộng 27.858 byte. Đã chạy chế độ chỉ đọc. Chưa chuyển checkpoint đang phục vụ.
3. Khi chuyển hẳn, thêm `--copy` sau dấu `-` của Python để sao chép sang hai tiền tố mới. Chỉ khởi động sau khi cả hai bản đã được xác minh. Script từ chối ghi đè. Nếu bị gián đoạn, giữ nguyên bản gốc và kiểm tra hai bản sao trước khi tiếp tục.
4. Bật Kafka và Feast server, chạy hai job rồi mở lại producer. Đối chiếu số đếm online và bản mới nhất trong Parquet offline trước khi nghiệm thu. Khi quay về chế độ chung cần đối soát offset và state trước khi phục hồi, tránh phát lại dữ liệu cũ.

```bash
docker compose -f compose.yaml -f compose.feast.yaml run --rm --no-deps -T --entrypoint python feast-server - < feature_repo/fork_stream_checkpoint.py
docker compose -f compose.yaml -f compose.spark.yaml --profile stream-split up -d --build stream-online stream-offline
```
