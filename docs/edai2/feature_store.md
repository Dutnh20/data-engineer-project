# Feature store: materialize tăng dần (T19, R11) và streaming push (T20, R12)

Phần 1–4: materialize batch. Phần 5: job streaming push clickstream lên online và offline.

## Tóm tắt kết quả

DAG `edai_feast_materialize` (mỗi giờ) đưa `feat_customer_orders_90d` của DP3 từ offline store (Parquet trên MinIO)
vào online store (PostgreSQL). Chạy thật ngày 16/12/2026 trên Compose local
([bằng chứng](evidence/feast_materialize_runs_v1.json)):

| Lần chạy | Nguồn | Kiểu | Cửa sổ | Dòng nạp / dòng nguồn | Khách online ở mốc cuối |
|---|---|---|---|---|---|
| Theo lịch 12:00 | `feat_v3` (1 snapshot 2025-01-02) | `initial` | [01-02, 01-02] | 2 000 / 2 000 | 2 000 / 2 000 |
| Theo lịch 13:00 | `feat_v3` | `up_to_date` | — | 0 | — |
| Sau khi DP3 công bố `feat_v4` (3 snapshot đến 2025-01-04) | `feat_v4` | `incremental` | (01-02, 01-04] | **4 000 / 6 000** | 2 000 / 2 000 |
| Chạy lại ngay | `feat_v4` | `up_to_date` | — | 0 | — |

Lần thứ ba chỉ đọc 2 snapshot mới, không đọc lại snapshot 01-02. Giá trị online đổi theo: khách 2 có
`f_customer_days_since_last_order` từ 1 lên 3, `event_ts` từ 2025-01-02 sang 2025-01-04.

## 1. Luồng

```
DP3 feat_customer_orders.py ──> s3://gold/_features/<feat_version>/_SUCCESS.json (ghi một lần) + runs/<run>/feat_customer_orders_90d/
Variable edai_feat_version ──> feast_apply: definitions.py đọc marker, trỏ FileSource customer_orders_90d vào bản đó
                           ──> materialize: materialize.py --end {{ data_interval_end }}
                                 lần đầu  : FeatureStore.materialize(start = snapshot cũ nhất, end)
                                 lần sau  : FeatureStore.materialize_incremental(end)   (start = mốc Feast giữ trong registry)
                                 đổi nguồn: nạp lại như lần đầu, rồi xóa khách mà bản mới không còn (kiểu reload)
                                 kiểm     : số khách trong online store có event_ts = end phải bằng số khách của snapshot đó
                               ──> /data/feast/materialize/<ts>.json
```

## 2. Quyết định

- **Mốc là thời gian của dữ liệu:** `end = min(data_interval_end, event_timestamp mới nhất của nguồn)`. Dữ liệu giả lập nằm ở 2025;
  nếu lấy giờ thật (2026) làm `end`, mốc của Feast sẽ vượt qua mọi snapshot đến sau và chúng không bao giờ được nạp.
- **Lần đầu dùng `materialize()`, không dùng `materialize_incremental()`:** khi chưa có mốc, Feast 0.69 lấy
  `start = giờ thật − TTL` (2 ngày), bỏ qua toàn bộ dữ liệu cũ hơn (đã đọc mã nguồn). Từ lần thứ hai mới dùng cơ chế tăng dần của Feast.
- **Đổi `feat_version` thì nạp lại cả lịch sử:** bản sửa thường có đúng các mốc snapshot cũ, nên nếu chỉ so mốc thời gian thì kết quả
  là `up_to_date` và online giữ mãi số sai. `materialize.py` so cột `created` của nguồn với `created_ts` trong online store:
  mỗi lần chạy DP3 ghi một giá trị `created`, khác nhau nghĩa là nguồn đã đổi, kể cả khi trỏ về bản cũ hơn.
- **Nguồn theo `feat_version`, chung cho mọi DAG:** Airflow truyền `FEAST_FEAT_VERSION` (Variable `edai_feat_version`) cho mọi task
  `feast apply`, gồm cả DAG RAG. Nếu không, mỗi lần DAG RAG apply sẽ trả nguồn khách hàng về đường dẫn mặc định. Đã kiểm:
  chạy `feast_apply` của DAG RAG sau khi đổi sang `feat_v4`, registry vẫn trỏ `feat_v4`. Giá trị Variable được kiểm bằng regex
  trước khi ghép vào đường dẫn S3.
- Cửa sổ của Dask offline store gồm cả hai đầu `[start, end]`. Ở lần tăng dần, snapshot đúng mốc `start` bị đọc lại nhưng upsert
  cho kết quả y hệt, nên báo cáo chỉ đếm dòng `> start`.
- Chỉ materialize `customer_orders_90d`: `customer_clickstream_live` ghi online qua push (T20), `document_chunks` do DAG RAG ghi.

## 3. Chạy

```bash
# Có snapshot mới hoặc bản sửa: chạy DP3 với feat_version mới, rồi trỏ Variable sang bản đó; lần chạy theo lịch kế tiếp nạp bản đó.
docker exec edai-synthetic-airflow-1 airflow variables set edai_feat_version <feat_version mới>
docker exec edai-synthetic-airflow-1 airflow dags trigger edai_feast_materialize
```

Khởi động lại container Airflow giữ nguyên Variable này (các Variable khác được nạp lại từ `compose.airflow.yaml`). DP3 cũng
lấy nó làm tên bản mặc định, nên chạy lại chuỗi DP1 → DP3 cho Gold hoặc số snapshot khác thì phải điền `feat_version` mới;
nếu không, DP3 báo lỗi thay vì ghi đè.

## 4. Test

- `feature_repo/tests/test_materialize.py`: 14 ca EP/BVA cho cửa sổ (lần đầu, snapshot đơn, trước dữ liệu, chênh 1 µs, không có gì mới,
  nguồn cũ hơn mốc, interval kết thúc trước snapshot mới nhất, nguồn đổi sang bản khác); đọc marker DP3; từ chối `feat_version` không an toàn
  (`../`, khoảng trắng, `;`, `/`, rỗng). Chạy cùng `bash feature_repo/check_local.sh` (27 test + kiểm tích hợp).
- `tests_airflow/test_dags.py`: thứ tự task, lịch `@hourly`, lệnh render, và hai DAG RAG/materialize apply cùng `feat_version`.

## 5. Streaming push (T20, R12)

Chạy thật ngày 16/12/2026 trên Compose local ([bằng chứng](evidence/stream_push_e2e_v1.json)):

| Kiểm | Kết quả |
|---|---|
| Sự kiện `event_ts = now` → online (SLA 2 phút) | **18 s**, đúng cả 4 feature |
| Sự kiện trùng `event_id` | bị loại (`views_1h` = 3, không phải 4) |
| Sự kiện trễ 10 phút (trong watermark 15 phút) | được đếm; hai cửa sổ đã đóng 14:30 và 14:35 được ghi offline |
| Offline Parquet + point-in-time (`get_historical_features`) | đúng giá trị online |
| `feast-server` tắt khi có sự kiện | push lỗi, job dừng, Docker restart 3 lần; server lên lại thì batch chạy lại từ checkpoint, online sau 23 s |

```
Kafka edai.clickstream ──> stream_features_push.py (Spark Structured Streaming, local[2], trigger 1 phút)
                             parse + watermark 15 phút + dropDuplicatesWithinWatermark(event_id)   (hàm của DP4)
                             groupBy(customer_id, window 1 giờ trượt 5 phút), outputMode update
                             foreachBatch: lọc window.end <= now + 5 phút ──> POST feast-server:6566/push (online_and_offline)
feast-server ──> online: PostgreSQL (upsert, giữ event_ts mới nhất)
             ──> offline: s3://feast-offline/clickstream_features.parquet
```

Feature: `views_1h` (`view`), `add_to_cart_1h` (`cart`), `checkouts_1h` (`order_placed`), `distinct_products_1h`.

**Quyết định**

- **Chỉ push cửa sổ đã đóng hoặc đang mở** (`window.end <= now + bước`). Một sự kiện nằm trong 12 cửa sổ trượt. Cửa sổ kết
  thúc xa hơn trong tương lai mới đếm được một phần giờ; nếu push, Feast (giữ `event_ts` lớn nhất) sẽ đè giá trị online
  bằng số đếm thiếu.
- **`event_timestamp = window.end`, thêm cột `created` = lúc push.** Cửa sổ đang mở được push lại mỗi batch với cùng
  `event_timestamp`. Có `created`, join point-in-time lấy bản mới nhất; không có, Dask chọn ngẫu nhiên giữa các bản trùng.
  File offline do `feature_repo/init_offline.py` tạo theo đúng thứ tự cột của body push. Script tự tạo lại file khi file
  rỗng và schema cũ, còn khi file đã có dữ liệu thì dừng, không ghi đè.
- **Đọc từ `latest`**: lịch sử đã có ở feature batch (T19). Chạy lại thì checkpoint
  (`s3a://silver/_streaming/feature_push_v1/_checkpoint`) quyết định offset.
- **At-least-once**: lỗi HTTP làm query dừng trước khi batch được commit. Push lại cho cùng kết quả online (upsert); offline
  thêm bản trùng, nhưng `created` mới hơn và giá trị y hệt.
- Push qua HTTP tới feature server, nên image Spark không cần cài Feast.

**Giới hạn**

- Online chỉ đổi khi khách có sự kiện mới. Khách ngừng hoạt động vẫn giữ giá trị của cửa sổ cuối cùng, với `event_ts` cũ;
  bên đọc dùng mốc đó, ví dụ `features_as_of` của ml-mcp.
- Dask ghi offline bằng cách viết lại cả file mỗi lần push: một writer tuần tự là đủ cho bài tập, nhưng không mở rộng được.
  Xem shortcut trong `definitions.py`.
- Connector Kafka tải từ Maven lúc khởi động (`--packages`, giống DAG DP4), nên container cần Internet lần đầu.
- Helm chart `helm/stream-push/` để tới giai đoạn K8s; CI/CD của job là T56 (R36).

**Chạy**

```bash
C="docker compose -f compose.yaml -f compose.spark.yaml -f compose.feast.yaml"
# Registry phải được apply trước (DAG edai_rag_pipeline: feast_apply + init_offline.py).
$C --profile stream up -d kafka feast-server stream-push
$C logs -f stream-push | grep batch_id        # mỗi trigger: {"batch_id", "pushed_rows", "pushed_at"}
```

**Test**: `tests_spark/test_stream_push.py` (4 ca) gồm:
- cửa sổ đang mở đếm đúng từng loại sự kiện;
- 12 cửa sổ đã đóng được push, còn cửa sổ tương lai thì không;
- sự kiện không có `customer_id` bị loại;
- thứ tự cột của body push.

Chạy bằng `spark-submit --master local[2] tests_spark/test_stream_push.py` trong image Spark. Kiểm tích hợp push có cột
`created` nằm trong `bash feature_repo/check_local.sh`.

## 6. TTL của từng feature view và lý do

TTL trả lời câu hỏi: giá trị cũ đến mức nào thì không nên dùng nữa? Trong Feast 0.69, TTL có tác dụng ở ba chỗ (đã đọc mã nguồn):

| Chỗ dùng | TTL làm gì |
|---|---|
| Ghép dữ liệu để train (offline) | Feature cũ hơn `t − TTL` bị coi là thiếu, không được ghép vào mốc `t` |
| `materialize_incremental` lần đầu | Chỉ nạp dữ liệu trong khoảng TTL gần nhất tính từ giờ thật (vì vậy lần đầu ta dùng `materialize()`, xem mục 2) |
| Đọc online | Giá trị quá hạn **vẫn được trả về**, chỉ đổi trạng thái thành `OUTSIDE_MAX_AGE` |

| Feature view | TTL | Vì sao không ngắn hơn | Vì sao không dài hơn |
|---|---|---|---|
| `customer_orders_90d` | 2 ngày | Bảng này có một bản mỗi ngày. TTL 1 ngày thì chỉ cần DP3 trễ vài giờ là mọi khách mất feature | Mỗi bản là tổng của 90 ngày nên đổi chậm, nhưng trễ quá một chu kỳ nghĩa là pipeline đã hỏng. Dùng tiếp dữ liệu cũ sẽ che lỗi đó đi |
| `customer_clickstream_live` | 1 ngày | Khách không có sự kiện thì không có bản ghi mới. TTL đúng bằng cửa sổ 1 giờ thì khách vừa nghỉ một lúc đã bị coi là thiếu feature, và một lần job streaming dừng để cập nhật làm cả tập khách bị như vậy | Hành vi trong một giờ của hôm qua không còn nói gì về ý định mua lúc này |
| `document_chunks` | 0 (không hết hạn) | Nội dung chính sách đúng cho đến khi có phiên bản mới, không phụ thuộc thời gian. Đặt hạn thì tìm kiếm mất tài liệu dù tài liệu không sai | Bản cũ không bị giữ mãi: pipeline RAG thay cả tập chunk khi có phiên bản tài liệu mới |

Vì đọc online không chặn giá trị quá hạn, bên đọc phải tự nhìn thời điểm: `ml-mcp` trả kèm `features_as_of`, là mốc cũ nhất trong các feature đã dùng.
