# Flink: xử lý streaming (baseline → tối ưu)

Flink SQL đọc hai topic Kafka do generator tạo: `edai.clickstream` (event muộn 5–10 phút ở thiết bị mobile) và `edai.payment_callbacks`
(callback gửi lại, ~1,5% trùng). Hai job so sánh trên cùng dữ liệu:

| File | Vai trò | Cấu hình |
|---|---|---|
| `flink_jobs/01_baseline.sql` | Baseline | `WATERMARK FOR ts AS ts` (không cho trễ), không loại trùng |
| `flink_jobs/02_optimized.sql` | Tối ưu (chính) | watermark trễ 15 phút, `ROW_NUMBER()` loại trùng theo `event_id`, state TTL 2 giờ, group window `TUMBLE` |
| `flink_jobs/02b_optimized_cte_tvf.sql` | Dự phòng B | Như trên nhưng CTE + window TVF `TUMBLE(TABLE ...)` |
| `flink_jobs/02c_optimized_count_distinct.sql` | Dự phòng C | `COUNT(DISTINCT event_id)` trong window TVF; không tính tổng tiền |

Mỗi job ghi vào thư mục riêng `output/flink_out/<baseline|optimized|optimized_cte_tvf|optimized_count_distinct>/`.
Tất cả đọc ở chế độ bounded (`scan.bounded.mode = latest-offset`), nên job tự kết thúc và kết quả so sánh được.

> **Kafka phải chứa đúng một lần replay.** Replay lịch sử lần hai lặp lại mọi `event_ts` và `event_id`: baseline coi cả lần
> sau là đến muộn và bỏ gần hết, nên số "mất do muộn" không còn ý nghĩa (số đo cũ ngày 29/10 bị lỗi này: topic có 28.084
> click = 2 × 14.042). Từ nay `produce` từ chối ghi vào topic đã có message; dùng `--fresh-topics` để xóa và tạo lại topic.

## Các vấn đề và cách xử lý

| Vấn đề | Baseline gây ra | Tối ưu |
|---|---|---|
| **Late arrival** | Watermark = event time lớn nhất; event đến sau khi cửa sổ đã đóng bị **bỏ** khỏi kết quả | Cho phép trễ 15 phút (> 10 phút trễ tối đa), event muộn vẫn vào đúng cửa sổ. Đo bằng số event thiếu so với số event thật trong Kafka |
| **Duplicate callback** | Mỗi bản trùng được đếm/cộng tiền thêm một lần | `ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY ts)`, giữ bản đầu |
| **State phình to** (vấn đề phát sinh khi loại trùng) | Không có state, nhưng dedup tối ưu cần nhớ mọi `event_id` | `table.exec.state.ttl = 2 h` giới hạn bộ nhớ; TTL phải lớn hơn khoảng cách tối đa giữa bản gốc và bản gửi lại (vài giây đến vài phút) |
| **Window processing** | — | Cửa sổ tumbling 5 phút theo event time (xem đoạn code bên dưới) |

### Đoạn code xử lý window

```sql
INSERT INTO click_windows_out
SELECT window_start, window_end, device_type, event_type, COUNT(*) AS cnt
FROM (SELECT event_id, device_type, event_type, ts
      FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY ts ASC) AS rn FROM clicks)
      WHERE rn = 1)
GROUP BY TUMBLE(ts, INTERVAL '5' MINUTE), device_type, event_type;
```

(Trích `02_optimized.sql`: cột đầu là `TUMBLE_START(ts, INTERVAL '5' MINUTE)`, `TUMBLE_END(...)`.) Truy vấn con loại trùng theo
`event_id`, rồi `TUMBLE` chia event theo `ts` (event time, parse từ `event_ts`) vào các cửa sổ 5 phút không chồng lấn.
Cửa sổ chỉ được phát kết quả khi watermark vượt `window_end`. Watermark của job tối ưu là `ts - 15 phút`, nên cửa sổ đóng
muộn hơn 15 phút so với event mới nhất; đổi lại event muộn không bị mất. Với `callbacks`, cùng cách này cho tổng số callback
và tổng tiền theo `result_code` mỗi 5 phút.

## Chạy

```powershell
docker compose build generator
docker compose -f compose.yaml -f compose.flink.yaml build jobmanager
docker compose up -d --wait kafka
# Một lần replay sạch: xóa/tạo lại topic rồi phát toàn bộ lịch (speed 0 vẫn giữ đúng thứ tự đến, tức vẫn có event muộn)
docker compose run --rm generator produce --out /data/smoke --bootstrap kafka:9092 --speed 0 --max-rate 2000 --fresh-topics
docker compose -f compose.yaml -f compose.flink.yaml up -d --wait jobmanager taskmanager
Remove-Item -Recurse -Force .\output\flink_out -ErrorAction SilentlyContinue
docker compose -f compose.yaml -f compose.flink.yaml exec jobmanager ./bin/sql-client.sh -f /opt/flink/jobs/01_baseline.sql
docker compose -f compose.yaml -f compose.flink.yaml exec jobmanager ./bin/sql-client.sh -f /opt/flink/jobs/02_optimized.sql
```

Mở http://localhost:8082 (Flink UI): tab **Completed Jobs**, bấm job để xem sơ đồ operator, bấm nút nguồn → **Detail** để xem biểu thức watermark.
Chờ các job `FINISHED` (TaskManager có 2 slot, job thứ ba trở đi xếp hàng) rồi so sánh với Kafka:

```powershell
docker compose run --rm --no-deps --entrypoint python -v "${PWD}:/work" -w /work generator scripts/summarize_flink.py --bootstrap kafka:9092
```

Script đọc hết hai topic làm nguồn sự thật, ghi `output\flink_summary.json` và thoát mã 2 nếu topic chứa nhiều lần replay.
Không có Kafka thì dùng `--report <stream_report.json của DP4>` (không có tổng tiền).

Nếu đã chạy `produce --fresh-topics`, DP4 phải dùng `stream_version` mới (checkpoint cũ trỏ tới offset của topic đã xóa).

## Kết quả đo (05/12 và 09/12/2026, dữ liệu `smoke`, 1 lần replay)

Kafka: 14.042 click (1.530 click mobile trễ 300–600 s theo kế hoạch), 2.302 callback = 2.268 callback duy nhất + 34 bản gửi lại.

| Chỉ số | Baseline | Tối ưu (02) | 02b | 02c |
|---|---|---|---|---|
| Click được đếm / thật | 13.625 / 14.042 (**mất 417** event muộn) | 14.042 / 14.042 | 14.042 | 14.042 |
| Callback được đếm / duy nhất | 2.302 / 2.268 (**thừa 34** bản trùng) | 2.268 / 2.268 | 2.268 | 2.268 |
| Tổng tiền callback | 92.085.506.000 (**thừa 1.020.503.000**) | 91.065.003.000 (đúng) | đúng | không tính |
| Số cửa sổ click / callback | 46 / 21 | 46 / 21 | 46 / 21 | 46 / 21 |
| Thời gian job (Flink UI) | 4,3 s | 1,3 s | 0,7 s | 0,8 s |

Không phải mọi event muộn đều bị baseline bỏ: event muộn chỉ mất khi cửa sổ của nó đã đóng (watermark đã vượt `window_end`).
DP4 Spark trên cùng dữ liệu (`stream_v2`) cho kết quả khớp: 14.042 click và 2.268 callback sạch, 0 trùng, 0 bị bỏ.
Thời gian job rất ngắn vì dữ liệu nhỏ; baseline chậm hơn chủ yếu do là job đầu tiên (khởi động JVM/connector).
Baseline và 02 chạy lại ngày 09/12/2026 cho đúng các số đếm trên (thời gian lấy từ lần này); 02b, 02c là số của ngày 05/12.

## Ảnh minh chứng (chạy ngày 09/12/2026, Flink 1.20.1)

Job bộ smoke xong trong vài giây, trước checkpoint đầu tiên (5 s), nên tab Watermarks và Checkpoints của Flink UI không có số liệu.
Watermark được chứng minh bằng biểu thức trong Detail của nút nguồn (ảnh 4, 5) và bằng kết quả từng cửa sổ (ảnh 6, 7).

![Completed Jobs](images/flink/01_completed_jobs.png)
*Ảnh 1: Hai job đã `FINISHED` trên cùng một lần replay Kafka: baseline (4 task, 4,3 s) và tối ưu (6 task, 1,3 s).
Mỗi job ghi cả `click_windows_out` và `callback_windows_out`.*

![Sơ đồ baseline](images/flink/02_baseline_graph.png)
*Ảnh 2: Sơ đồ operator của baseline: nguồn Kafka → `LocalWindowAggregate` → `GlobalWindowAggregate` → sink, không có bước loại trùng.*

![Sơ đồ tối ưu](images/flink/03_optimized_graph.png)
*Ảnh 3: Sơ đồ của bản tối ưu có thêm nút `Deduplicate` (giữ bản đầu theo `event_id`, sắp theo event time) trước
`GroupWindowAggregate` (cửa sổ `TUMBLE` 5 phút).*

![Watermark baseline](images/flink/04_source_baseline.png)
*Ảnh 4: Detail nút nguồn của baseline: `watermark=[TO_TIMESTAMP(...)]`, tức watermark bằng đúng event time, không cho trễ.*

![Watermark tối ưu](images/flink/05_source_optimized.png)
*Ảnh 5: Detail nút nguồn của bản tối ưu: `watermark=[-(TO_TIMESTAMP(...), 900000:INTERVAL MINUTE)]`, tức `ts - 15 phút`.*

![Callback: baseline so với tối ưu](images/flink/06_diff_callbacks.png)
*Ảnh 6: So sánh file kết quả callback của hai job trong VS Code (dòng đỏ: baseline, dòng xanh: tối ưu). Cửa sổ 00:00–00:05,
`SUCCESS`: baseline đếm 222 callback, tổng 9.256.852.000; bản tối ưu đếm 218, tổng 9.116.982.000. Bốn callback gửi lại
bị baseline cộng thêm.*

![Click: baseline so với tối ưu](images/flink/07_diff_clicks.png)
*Ảnh 7: So sánh file kết quả click (dòng đỏ: baseline, dòng xanh: tối ưu). Cửa sổ 23:55–00:00: baseline đếm `mobile`/`view` 207
và `cart` 51; bản tối ưu đếm 210 và 53. Chỉ dòng `mobile` lệch, dòng `desktop` giống nhau: phần chênh là event mobile đến muộn
bị baseline bỏ vì cửa sổ đã đóng.*

![flink_summary.json](images/flink/08_summary.png)
*Ảnh 8: `output\flink_summary.json` so hai job với Kafka (nguồn sự thật): baseline mất 417 click và thừa 34 callback
(thừa 1.020.503.000 tiền); bản tối ưu khớp 14.042 click và 2.268 callback.*

## Phạm vi kiểm thử

Bốn job đã chạy thật trên Flink 1.20.1 + Kafka 4.0.1 (Docker Desktop) và cho kết quả như bảng trên.
Jar connector Kafka được ghim checksum SHA-256 trong `infra/flink/Dockerfile` (SHA-1 khớp file `.sha1` trên Maven Central).
