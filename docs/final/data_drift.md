# Drift theo cấu hình và bảng label (sheet final, F15–F17)

| Mục | Kết quả |
|---|---|
| F15, F16 Drift sinh bằng cấu hình | Khối `drift` trong [configs/ml_drift.json](../../configs/ml_drift.json); từ ngày bắt đầu, tỷ lệ khách mua trong 7 ngày giảm từ khoảng 14,6% còn khoảng 12,1% |
| F17 Bảng label 2 cột | Lệnh `labels` ghi `customer_id, label` cho 34 mốc thời gian, mỗi mốc 20 000 khách |

## 1. Drift là gì ở đây

Model học hành vi của quá khứ. Khi hành vi đổi, model vẫn trả lời nhưng sai dần, và không có lỗi nào hiện ra. Bộ `ml_drift` tạo đúng
tình huống đó: 250 ngày đầu giống hệt bộ `ml_history`, từ ngày 250 (08/09/2025) ba hành vi đổi cùng lúc.

```json
"drift": {"start_day": 250, "loyal_order_share": 0.3, "completed_fraction": 0.65, "quantity_multiplier": 2}
```

| Khóa | Bình thường | Sau drift | Feature bị ảnh hưởng |
|---|---|---|---|
| `loyal_order_share`: phần đơn đến từ 20% khách thân thiết | 0,6 | 0,3 | Số đơn 90 ngày, số ngày từ đơn cuối |
| `completed_fraction`: phần đơn hoàn tất | 0,85 | 0,65 | Số đơn hoàn tất, tổng chi, và cả nhãn |
| `quantity_multiplier`: hệ số số lượng mỗi dòng hàng | 1 | 2 | Giá trị đơn trung bình, tổng chi |

- Chỉ cần khai báo khóa muốn đổi; khóa không khai báo giữ mức bình thường. Giá trị ngoài giới hạn hoặc khóa lạ bị từ chối trước khi
  ghi file nào.
- Ngày bắt đầu là 250 để sau đó còn hơn 90 ngày: các mốc cuối có cửa sổ feature 90 ngày chỉ gồm đơn đã drift.
- Drift đổi hành vi nhưng không phá hợp đồng dữ liệu. Bản đầu tiên tăng giá bán 1,4 lần, và DP2 chặn lại đúng luật: 140 192 dòng
  hàng có `unit_price` khác `base_price` của sản phẩm. Vì vậy drift đổi số lượng, còn giá vẫn là giá niêm yết.
- Đơn trước ngày bắt đầu giống hệt bộ không drift, vì hai bộ dùng cùng seed và cùng thứ tự số ngẫu nhiên.
- Config không có `drift` giữ nguyên fingerprint cũ, nên các bộ đã công bố vẫn dùng được. Đã kiểm: sinh lại `ml_history` bằng code mới,
  63/63 file trùng SHA256 với bản cũ.

## 2. Bảng label

Nhãn trả lời câu hỏi: khách có đơn hoàn tất trong khoảng `(t, t + 7 ngày]` không. Mỗi mốc `t` là một file Parquet **đúng hai cột**
`customer_id, label`. Thời điểm `t` nằm ở tên thư mục (`as_of=2025-04-14/labels.parquet`), nên ghép với feature theo `customer_id` tại
cùng mốc là đúng thời điểm, không lấy nhầm thông tin tương lai.

- Các mốc `t` theo đúng quy tắc của DP3 (nửa đêm sau ngày có đơn cuối, lùi dần), nên khớp với bảng feature.
- Mốc có cửa sổ 7 ngày chưa kết thúc trong dữ liệu thì bị bỏ, không gán 0. Với 36 mốc của DP3 còn lại 34.
- Mỗi phiên bản nhãn chỉ ghi một lần. Gọi lại với tham số khác thì báo lỗi.

## 3. Chạy

```bash
python -m edai_generator offline --config configs/ml_drift.json --out output/ml_drift
python -m edai_generator validate --out output/ml_drift --checksums
python -m edai_generator labels --out output/ml_drift --label-version ml_drift_feat_v1 --snapshots 36
python -m edai_generator labels-upload --out output/ml_drift --label-version ml_drift_feat_v1   # s3://gold/_labels/<version>/
```

`--label-version` đặt trùng `feat_version` của DP3 mà nhãn đi kèm. Test: [tests/test_drift_labels.py](../../tests/test_drift_labels.py).
