# DAG kiểm drift và tự train lại (sheet final, F49, F50)

| Mục | Kết quả |
|---|---|
| F49 DAG định kỳ đọc offline feature store, đo drift, đẩy lên Grafana qua PushGateway | Dữ liệu bình thường: PSI cao nhất 0,007. Dữ liệu đã đổi: 4/5 feature và cả dự đoán vượt ngưỡng 0,2 |
| F50 Có drift thì gọi API của Kubeflow để train lại | DAG tự tạo một lần chạy KFP và chờ nó xong, 9 phút 31 giây |

Số đo và log: [drift_retrain_v1.txt](evidence/drift_retrain_v1.txt).

## 1. DAG làm gì

```mermaid
flowchart LR
  fs[(Feast offline store<br/>MinIO)] -->|"1. bản feature mới nhất, 20 000 khách"| check
  ml[MLflow] -->|"2. model production và phân phối lúc test"| check
  check[check_drift] -->|"3. PSI từng feature"| pg[PushGateway] --> gf[Grafana]
  check -->|"4. true / false"| gate[drifted]
  gate -->|"5. true"| retrain[retrain]
  retrain -->|"6. tạo run, chờ kết quả"| kfp[Kubeflow Pipelines]
```

| Task | Việc | Khi trượt |
|---|---|---|
| `check_drift` | [ml/drift_job.py](../../ml/drift_job.py): lấy feature qua Feast, cho model production dự đoán, tính PSI, đẩy metric | DAG đỏ, không train |
| `drifted` | Dòng cuối là `true` thì đi tiếp, không thì bỏ qua phần sau | |
| `retrain` | Gọi API của KFP với đúng bản feature vừa kiểm | DAG đỏ; model đang phục vụ không bị đụng tới |

DAG chạy mỗi ngày ([edai_drift.py](../../airflow/dags/edai_drift.py)). Không cần nhãn: khách có mua hay không thì 7 ngày sau mới biết, còn phân phối của feature thì
so được ngay.

![DAG edai_drift chạy đủ ba task trên dữ liệu đã đổi](evidence/airflow_drift_v1.png)

Ảnh chứng minh: ở lần chạy `drift_v3` cả ba task xanh. Hai cột có ô `retrain` màu hồng là lúc không có drift, hoặc cổng còn lỗi (mục 3).

## 2. Kết quả trên hai bộ dữ liệu

PSI trên 0,2 là đã đổi rõ. Bộ thứ hai do generator tạo ra với hành vi khách hàng khác đi từ 08/09/2025 ([data_drift.md](data_drift.md)).

| Feature | Bình thường | Đã đổi |
|---|---|---|
| Giá trị đơn trung bình 90 ngày | 0,000 | **1,006** |
| Số đơn 90 ngày | 0,000 | **0,564** |
| Số đơn hoàn tất 90 ngày | 0,000 | **0,385** |
| Tổng chi 90 ngày | 0,000 | **0,224** |
| Số ngày từ đơn cuối | 0,007 | 0,176 |
| Dự đoán của model | 0,001 | **0,388** |
| **Kết luận** | Không train lại | Train lại |

![Dashboard drift trong Grafana](evidence/drift_dashboard_v1.png)

Ảnh chứng minh: số đo của DAG tới Grafana qua PushGateway (hàng trên), nằm cùng dashboard với drift trực tiếp của `drift-api`, số request và số pod. Lần
kiểm này so model v13 với `ml_drift_feat_v1`.

**Drift trực tiếp cũng báo đỏ, và đúng.** Online store đang giữ bộ nhỏ `feat_v5` (2 000 khách), nơi hầu hết khách vừa đặt hàng hôm trước; model lại học từ
`ml_feat_v1` (20 000 khách, một năm), nên PSI của "số ngày từ đơn cuối" lên 7,4. Khi vận hành thật, cả hai phải cùng đọc một nguồn. Ở đây online store
được giữ nguyên vì bộ câu hỏi mẫu của các agent dựa vào nó.

![Pipeline train lại do DAG tạo ra](evidence/kfp_retrain_v1.png)

Ảnh chứng minh: run `train-ml_drift_feat_v1` do DAG tạo, đủ sáu bước.

**Model mới không được lên production**, và đó là kết quả đúng. v14 có ROC-AUC 0,536 trên dữ liệu mới, dưới ngưỡng 0,65, nên cổng promotion giữ v13. Sau khi hành vi đổi,
nhóm khách thân thiết không còn mua khác hẳn nhóm còn lại, nên cả hai model đều khó đoán hơn. Train lại tự động chỉ an toàn khi có cổng chặn như vậy; việc tiếp theo là của
người: tìm feature mới cho hành vi mới.

## 3. Ba lỗi chỉ lộ ra khi chạy thật

| Lỗi | Nguyên nhân | Sửa |
|---|---|---|
| `check_drift` nhận 403, rồi treo khi tải file từ MLflow | Airflow đứng ngoài cluster. MLflow từ chối tên máy lạ; link tải có chữ ký lại trỏ tới tên chỉ có trong cluster | Thêm tên máy vào danh sách của MLflow; MinIO nhận thêm đúng tên đó trên mạng của cluster |
| Đọc danh sách khách báo sai đường dẫn | pyarrow cần `bucket/key` khi đã có `filesystem`, không nhận `s3://` | Bỏ tiền tố; test nay đọc thư mục Parquet thật |
| **Có drift nhưng không train** | `DockerOperator` trả về khối log cuối, có thể gồm nhiều dòng, nên `true` không bao giờ khớp | So đúng dòng cuối; test có thêm ca nhiều dòng |

Lỗi thứ ba nguy hiểm nhất: DAG vẫn xanh, chỉ là không bao giờ train lại.

## 4. Chạy lại

```bash
bash infra/local/cluster.sh ml        # MLflow, KFP, cổng cho Airflow (infra/local/k8s/airflow-access.yaml)
docker exec edai-synthetic-airflow-1 airflow dags trigger edai_drift -c '{"ml_feat_version":"ml_drift_feat_v1"}'
```
