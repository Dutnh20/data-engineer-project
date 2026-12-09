# Tối ưu Spark trên dữ liệu skew (baseline → tối ưu)

Công cụ: `spark_jobs/bench_offline.py`. Mỗi lần chạy là một Spark app riêng (`EDAI-BENCH-<mode>`), nên có thể so sánh từng app trên
Spark History Server (http://localhost:18081). Kết quả số liệu nằm ở `output\bench\<gold_version>\bench_results.jsonl`.

## Workload

Khóa skew thật của dữ liệu là `shipping_city`: khoảng 80% đơn giao TP.HCM (xem `key_distribution` trong mỗi dòng kết quả).
`product_id` **không** skew vì mỗi đơn chọn sản phẩm ngẫu nhiên đều; bản benchmark cũ join theo `product_id` nên chênh lệch
task ở baseline chỉ đến từ 200 partition quá nhỏ, không phải từ skew. Kết quả cũ đó đã chuyển sang `bench_results_20261026_old.jsonl`.

Truy vấn "tỷ trọng doanh thu của từng danh mục trong thành phố":

1. `fact_order_items` JOIN `fact_orders` theo `order_id` (phân bố đều) để lấy `shipping_city`.
2. `city_totals` = tổng doanh thu theo `shipping_city` (3 dòng).
3. JOIN với `city_totals` theo `shipping_city`: **join skew**, khoảng 80% dòng dồn vào một partition.
4. JOIN `dim_product` theo `product_id` để lấy `category`, rồi GROUP BY `shipping_city, category`.

Chỉ các job của lần đo (job group `bench-<mode>`) được tính vào số liệu stage; bước tìm khóa nóng và checksum được tách riêng.

## Các mức (mỗi mức thêm một thay đổi so với mức trước, trừ salting)

| Mode | Cấu hình | Giả thuyết |
|---|---|---|
| `baseline` | AQE tắt, không broadcast, 200 shuffle partition | Điểm xuất phát: nhiều partition nhỏ, partition của khóa hot rất lớn |
| `aqe` | AQE bật | Gộp partition nhỏ; giảm overhead lập lịch |
| `aqe_skew` | AQE + skew join (ngưỡng hạ xuống để thấy tác dụng ở quy mô lab) | Tách partition lệch thành nhiều task |
| `broadcast` | AQE + broadcast `city_totals` và `dim_product` | Bỏ shuffle phía bảng lớn ở join skew theo `shipping_city` |
| `salting` | Cấu hình baseline + muối `shipping_city` nóng (mặc định 1 khóa, 16 nhóm) | Chia đều khóa nóng thủ công, không phụ thuộc AQE |

Mọi mode phải cho **cùng checksum** (`revenue_checksum`, `lines_checksum`, `result_rows`); nếu khác nhau là bản tối ưu sai.

## Chạy

Cần Gold của bộ lớn. Dựng bộ `ml_history` qua Airflow bằng cách Trigger DP1 và DP2 với config
`{"source_prefix":"synthetic/ml_history","bronze_version":"ml_v1","silver_version":"ml_v1","gold_version":"ml_gold_v1"}`
(sau khi `generator offline/validate/upload` bộ `ml_history`, xem `docs/large_data.md`), rồi:

```powershell
$c = "docker compose -f compose.yaml -f compose.spark.yaml"
docker compose up -d minio
foreach ($m in "baseline","aqe","aqe_skew","broadcast","salting") {
  Invoke-Expression "$c run --rm --no-deps --entrypoint /opt/spark/bin/spark-submit spark-job --master local[2] --driver-memory 2g /opt/app/spark_jobs/bench_offline.py --mode $m --gold-version ml_gold_v1 --runs 2 --out /data/bench/ml_gold_v1"
}
Get-Content .\output\bench\ml_gold_v1\bench_results.jsonl | ForEach-Object { $_ | ConvertFrom-Json } |
  Select-Object mode, seconds_best, shuffle_read_bytes, memory_spilled_bytes, max_task_to_median_ratio, result_rows, revenue_checksum | Format-Table
```

`--runs 2` đo hai lần và lấy lần nhanh nhất để giảm nhiễu. Có thể thử nhanh trên bộ nhỏ bằng `--gold-version gold_v2`.

## Đọc Spark UI (chụp ảnh cho từng mode)

Mở http://localhost:18081, bấm app `EDAI-BENCH-<mode>`:
1. **SQL / DataFrame**: xem plan. `baseline` dùng `SortMergeJoin`; `broadcast` dùng `BroadcastHashJoin`; mode AQE có nhãn `AQEShuffleRead` (gộp partition) hoặc `skew`.
2. **Stages** → bấm stage có shuffle read: bảng *Summary Metrics for tasks* cho `Duration` Median vs Max. Tỉ lệ Max/Median lớn là dấu hiệu skew; đây chính là cột `max_task_to_median_ratio`.
3. Cột **Shuffle Read** và **Spill** của stage; số task của stage (200 task nhỏ so với ít task đã được gộp).

## Kết quả (chạy ngày 09/12/2026 trên `ml_gold_v1`)

Dữ liệu: 200.000 đơn, 500.210 dòng hàng. `key_distribution`: Hồ Chí Minh 79,79%, Đà Nẵng 10,38%, Hà Nội 9,83%.
Spark 3.5.6 `local[2]`, driver 2 GB, `--runs 2` (lấy lần nhanh nhất). Kết quả thô: `output\bench\ml_gold_v1\bench_results.jsonl`
(bản chạy cũ theo `product_id` lưu ở `bench_results_20261026_old.jsonl`).

| Mode | Thời gian tốt nhất (s) | Hai lần đo (s) | Số stage | Shuffle read | Spill | Max/Median task | Plan trên Spark UI |
|---|---:|---|---:|---:|---:|---:|---|
| baseline | 6,57 | 12,65 / 6,57 | 18 | 54,3 MB | 0 | 218,0 | `SortMergeJoin`, stage 200 task |
| aqe | 2,47 | 3,79 / 2,47 | 18 | 53,4 MB | 0 | 1,0 | `SortMergeJoin` + `AQEShuffleRead` (gộp còn 2 task) |
| aqe_skew | 2,40 | 4,30 / 2,40 | 18 | 53,4 MB | 0 | 1,31 | như `aqe`; không có nút skew (xem diễn giải) |
| broadcast | **1,18** | 2,26 / 1,18 | 12 | **6,1 KB** | 0 | — | `BroadcastHashJoin`, không còn shuffle phía bảng lớn |
| salting | 7,32 | 10,77 / 7,32 | 20 | 57,6 MB | 0 | 87,3 | `SortMergeJoin`, khóa nóng: Hồ Chí Minh × 16 nhóm |

Cả 5 mode cho cùng `result_rows` = 9, `revenue_checksum` = 8.008.621.030.000 và `lines_checksum` = 500.210, nên các bản tối ưu không làm sai kết quả.
App id trên History Server: baseline `local-1796829825874`, aqe `local-1796829880652`, aqe_skew `local-1796829909421`,
broadcast `local-1796829938400`, salting `local-1796829961295`.

### Diễn giải

- **Triệu chứng ở baseline.** Stage 22 (join theo `shipping_city`) có 200 task: median 2 ms, max 436 ms, tỉ lệ 218. Các stage 12, 30, 40 có tỉ lệ
  tương tự (182; 181,5; 239). Tỉ lệ này phóng đại mức skew: chỉ có 3 thành phố nên khoảng 197 trong 200 partition rỗng và median là task rỗng.
  Điều thật sự xảy ra là một task ôm khoảng 80% dữ liệu (Hồ Chí Minh) trong khi 199 task còn lại gần như không làm gì nhưng vẫn tốn chi phí lập lịch.
- **AQE (6,57 → 2,47 s, −62%).** Phần lớn mức giảm đến từ việc gộp 200 partition nhỏ còn 2 task, không phải từ xử lý skew. Shuffle read gần như không đổi.
- **AQE + skew join (2,40 s, khác `aqe` trong mức nhiễu).** Skew join **không được kích hoạt**: plan cuối không có partition nào bị đánh dấu skew.
  Ở `SortMergeJoin` theo `shipping_city`, phía `city_totals` là `HashAggregate` nằm giữa `Sort` và shuffle read, trong khi quy tắc `OptimizeSkewedJoin`
  chỉ tách partition khi cả hai phía đọc thẳng từ shuffle. Stage 18 có 3 task chỉ vì `advisoryPartitionSizeInBytes` = 4 MB làm AQE gộp thành 3 partition.
  Bài học: bật cấu hình skew join chưa đủ, phải xem plan để biết nó có chạy không; với truy vấn dạng này, broadcast hoặc salting mới xử lý được khóa nóng.
- **Broadcast (1,18 s, −82% so với baseline).** `city_totals` (3 dòng) và `dim_product` được gửi tới mọi executor, nên join skew không cần shuffle nữa:
  shuffle read giảm từ 54,3 MB xuống 6,1 KB và số stage từ 18 xuống 12. Ngưỡng `autoBroadcastJoinThreshold` 64 MB lớn hơn cả `fact_orders` ở quy mô này,
  nên Spark broadcast luôn cả bảng đó; với dữ liệu 100 GB ngưỡng này phải hạ lại để tránh tràn bộ nhớ driver.
- **Salting (7,32 s, chậm hơn baseline 11%).** Muối khóa nóng làm task lớn nhất nhỏ đi (tỉ lệ 218 → 87) nhưng thêm 2 stage và 3,3 MB shuffle để nhân
  bản `city_totals`. Ở 200.000 đơn và 2 core, chi phí đó lớn hơn lợi ích. Salting chỉ đáng dùng khi không bật được AQE và partition nóng lớn đến mức
  gây spill.
- **Chọn cho pipeline.** DP2 và DP3 đã bật `spark.sql.adaptive.enabled=true` và dùng `--shuffle-partitions 8` (mặc định trong job, Airflow không
  ghi đè), tức là cấu hình `aqe`. Bảng tra nhỏ nên được broadcast; không dùng salting.

### Ảnh Spark UI (chụp ngày 09/12/2026 từ History Server, http://localhost:18081)

**Baseline, stage 22 (join theo `shipping_city`).** 200 task nhưng *Locality Level Summary* chỉ có 3 task Node local (có dữ liệu) và 197 task Process local (rỗng).
Duration median 2,0 ms, max 0,4 s. Task lớn nhất đọc 4,6 MiB / 399.306 bản ghi, tức 79,8% trong 500.210 dòng hàng: đó là partition Hồ Chí Minh.

![Baseline stage 22](images/spark/01_baseline_stage.png)

**AQE gộp partition (aqe_skew, Query 2).** `Exchange` ghi 200 partition, `AQEShuffleRead` đọc lại thành 2 partition
(`number of coalesced partitions: 2`). Đây là nguồn chính của mức giảm 6,57 → 2,4 s.

![AQE coalesce](images/spark/02_aqe_coalesce.png)

**Vì sao skew join không chạy (aqe_skew, Query 2).** `SortMergeJoin` theo `shipping_city`: phía trái đọc thẳng `AQEShuffleRead` → `Sort`, phía phải là
`AQEShuffleRead` → `HashAggregate` (3 dòng `city_totals`) → `Sort`. Không có nút nào ghi nhận skew; các `AQEShuffleRead` chỉ có `coalesced partitions`.

![AQE skew join](images/spark/03_aqe_skew_join.png)

**Broadcast (Query 2).** `city_totals` (3 dòng) và `dim_product` (10.000 dòng) đi qua `BroadcastExchange` rồi vào `BroadcastHashJoin`;
mỗi join cho ra 500.210 dòng, không có `Exchange` phía bảng lớn.

![Broadcast plan](images/spark/04_broadcast_plan.png)

**Broadcast cả `fact_orders`.** Với ngưỡng 64 MB, Spark broadcast luôn `fact_orders` (200.000 dòng, `data size: 17.5 MiB`) để join với 500.210 dòng hàng.
Ở quy mô 100 GB phải hạ ngưỡng, nếu không driver sẽ hết bộ nhớ.

![Broadcast fact_orders](images/spark/05_broadcast_fact_orders.png)

**Salting, stage 18 (join theo khóa đã muối).** Vẫn 200 task, nhưng giờ có 18 task có dữ liệu (Node local 18 = 16 nhóm muối của Hồ Chí Minh + Đà Nẵng + Hà Nội).
Task lớn nhất chỉ đọc 641,7 KiB / 51.941 bản ghi (so với 4,6 MiB / 399.306 ở baseline); mỗi nhóm Hồ Chí Minh khoảng 24.900 bản ghi.
Duration median 3,0 ms, max 0,3 s. Skew đã được chia đều, nhưng chi phí thêm stage và nhân bản `city_totals` làm tổng thời gian chậm hơn baseline.

![Salting stage 18](images/spark/06_salting_stage.png)

## Lưu ý trung thực khi diễn giải

- Chạy `local[2]` nên chỉ 2 task song song; cải thiện do skew sẽ nhỏ hơn trên cluster nhiều core. Nếu `baseline` chậm chủ yếu vì 200 partition nhỏ,
  hãy ghi rõ mức cải thiện đến từ gộp partition (AQE), không phải từ skew.
- Thử trên dữ liệu skew tổng hợp nhỏ (180.000 dòng, local) cho thấy cả 5 mode cùng checksum, `broadcast` giảm shuffle mạnh nhất và baseline có
  Max/Median ≈ 18; số này chỉ chứng minh harness đúng, **không** dùng làm kết quả của bạn.
- Tích hợp pipeline: xem mục "Chọn cho pipeline" ở trên.
