# Hai ý tưởng mới (sheet final, F57, F58)

| Ý tưởng | Kết quả đo được |
|---|---|
| 1. Giải thích từng dự đoán bằng TreeSHAP | API trả lời "vì sao" cho từng khách; tổng các phần bằng đúng điểm số của model ([explanation_v1.txt](evidence/explanation_v1.txt)) |
| 2. Test hợp đồng API bằng Schemathesis | Tìm ra 5 lỗi ở 4 trên 5 route mà các test viết tay không thấy, nay đã sửa ([schemathesis_v1.txt](evidence/schemathesis_v1.txt)) |

Cả hai chưa dùng ở edai-1 (Iceberg, dbt) và edai-2 (Ragas, Chaos Mesh).

## 1. Vì sao khách này có xác suất 43%

Một con số 0,43 không đủ để bộ phận chăm sóc khách hành động. Đường này trả thêm lý do, mạnh nhất trước:

```bash
curl -u admin:<mật khẩu> https://api.edai.localhost/v1/customers/7/purchase-propensity/explanation
```

| Feature của khách 7 | Giá trị | Ảnh hưởng (log-odds) |
|---|---|---|
| Xác suất nền, chưa nhìn vào khách | 14,5% | |
| `f_customer_total_orders_90d` | 23 đơn | **+1,44** |
| `f_customer_total_spend_vnd_90d` | 871 952 000 đ | +0,05 |
| Các feature còn lại | | gần 0 |
| **Xác suất cuối** | **43,1%** | |

Khách này được đánh giá cao gần như chỉ vì đặt 23 đơn trong 90 ngày.

- **Cách làm:** SHAP chia công bằng điểm số cho từng feature. Với model cây, XGBoost tính chính xác được ngay (`pred_contribs`), nên không cần thư viện
  mới và không phải lấy mẫu gần đúng. Code: `explain()` trong [predictor.py](../../ml/serving/predictor.py), gọi qua lệnh `:explain` có sẵn của KServe.
- **Kiểm chứng:** nền + tổng ảnh hưởng = log-odds của chính dự đoán (−0,2767 ở cả hai cách tính). Test so điều này trên nhiều dòng.
- **Giới hạn:** lý do nói model đã dựa vào đâu, không nói điều gì khiến khách mua hàng.

## 2. Tài liệu API có đúng với API không

Client viết code theo `/openapi.json`. Nếu API trả thứ mà tài liệu không nói, client hỏng dù mọi unit test đều xanh. Schemathesis đọc tài liệu đó, tự
sinh request đúng và sai cho từng route, rồi đối chiếu câu trả lời với chính tài liệu.

Lần chạy đầu tìm ra:

| API | Lỗi | Sửa |
|---|---|---|
| `POST /v1/drift` | Feature lạ nhận 422 với `detail` là một chuỗi, trong khi tài liệu nói là một mảng | Tên feature thành kiểu dữ liệu, nên mọi lỗi 422 có cùng một dạng |
| `POST /v1/drift` | Tài liệu cho phép mọi tên feature, API lại từ chối | Tài liệu nay liệt kê đúng các feature của model |
| `POST /events` | Body bắt buộc nhưng tài liệu không nói | Đây là đường nội bộ của Knative: bỏ khỏi tài liệu công khai |
| Hai route của `ml-mcp` | 404 không có trong tài liệu (502, 503 cũng vậy) | Khai báo cả ba mã cùng dạng body |

Test nằm trong bộ test thường của mỗi service ([drift-api](../../services/drift-api/tests/test_contract.py),
[ml-mcp](../../services/ml-mcp/tests/test_contract.py)), nên CI chặn được lỗi loại này ở mọi lần deploy sau.
