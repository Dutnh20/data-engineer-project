# Notebook, huấn luyện nhiều node và version dữ liệu (sheet final, F22, F24, F26)

| Mục | Kết quả |
|---|---|
| F22 Notebook | [purchase_propensity.ipynb](../../ml/notebooks/purchase_propensity.ipynb), chạy từ đầu đến cuối trên dữ liệu thật: ROC-AUC 0,693 trên test, log-loss 0,371 (đoán theo tỷ lệ trung bình: 0,414) |
| F24 Distributed training | Bước train của pipeline KFP tạo một TrainJob 2 node; mỗi node giữ 230 000 dòng riêng và cùng dựng một model |
| F26 Version dữ liệu tăng dần | Mỗi lần train là một version DVC; chỉ mốc thời gian đã đổi mới được tải lên |

## 1. Notebook

Notebook có đúng các bước của pipeline và gọi cùng các hàm trong [ml/training.py](../../ml/training.py), nên hai nơi không thể tính khác nhau:

| Bước | Notebook | Pipeline KFP |
|---|---|---|
| Đọc label (2 cột) và feature qua Feast, rồi ghép | mục 1, 12 mốc gần nhất | `load-data`, cả 34 mốc |
| Chia train / validation / test theo thời gian | mục 2 | `split-data` |
| Train XGBoost, dừng sớm theo validation | mục 3, một máy | `train-model`, 2 node |
| Đánh giá, so với đoán theo tỷ lệ trung bình | mục 4 | `evaluate-model` |
| Lưu model | mục 5, `.joblib` | `register-model`, `promote-model` (MLflow) |

Chạy lại (khoảng 2 phút, cần MinIO của Compose đang chạy; khóa đọc từ `.env`, không ghi vào notebook):

```bash
set -a; . ./.env; set +a
docker run --rm --user root --network edai-synthetic_default -v "$PWD/ml/notebooks:/nb" -e FEAST_S3_ENDPOINT=http://minio:9000 \
  -e AWS_ACCESS_KEY_ID="$MINIO_ROOT_USER" -e AWS_SECRET_ACCESS_KEY="$MINIO_ROOT_PASSWORD" edai/ml:dev sh -c '
    pip install -q nbconvert==7.17.0 ipykernel==7.2.0 matplotlib==3.10.8 &&
    python -m nbconvert --to notebook --execute --inplace /nb/purchase_propensity.ipynb'
```

Đường ROC có một góc gãy rõ vì dữ liệu tổng hợp chỉ có hai nhóm khách: 20% khách thân thiết mua đều và phần còn lại mua thưa. Model tách được hai nhóm đó;
trong từng nhóm việc mua gần như ngẫu nhiên, nên AUC không thể cao hơn nhiều.

## 2. Huấn luyện nhiều node

```
train-model (KFP) ──1──> s3://ml-data/_work/<job>/  train-0, train-1, validation-0, validation-1, params.json
                  ──2──> TrainJob (Kubeflow Trainer 2.4) ──> pod node-0-0 (rank 0, tracker) <──histogram──> pod node-0-1 (rank 1)
                  <─3── model.joblib do rank 0 ghi; thư mục tạm được xóa
```

- Dùng [Kubeflow Trainer](../../infra/helm/values/kubeflow-trainer.yaml) với runtime XGBoost. Trainer cấp cho mỗi pod số thứ tự và địa chỉ của rank 0;
  code ở [ml/distributed.py](../../ml/distributed.py).
- Dữ liệu chia xen kẽ (dòng 0, 2, 4… và 1, 3, 5…), nên phần nào cũng có đủ mọi mốc thời gian và mọi khách.
- Các node trao đổi **histogram của gradient**, không trao đổi dòng dữ liệu. Vì vậy hai node cùng dựng ra một model chung, không phải hai model rồi lấy trung bình.
- Bộ dữ liệu này nhỏ (train 1,5 giây), nên ở đây nhiều node không nhanh hơn một node. Cái được chứng minh là cơ chế: tăng tham số `nodes` của pipeline là đủ khi dữ liệu
  không còn vừa một máy.

Log thật của hai pod, lượt chạy `0d1a67f0` (đầy đủ ở [evidence/training_v1.txt](evidence/training_v1.txt)):

```
{"rank": 0, "workers": 2, "own_rows": 230000, "trees": 97, "seconds": 1.5}
{"rank": 1, "workers": 2, "own_rows": 230000, "trees": 97, "seconds": 1.5}
```

Model này thành version 13 và qua cổng promotion: log-loss 0,37065 so với 0,37081 của bản production cũ (v12, một máy), ROC-AUC 0,6993 so với 0,6964.

## 3. Version dữ liệu tăng dần

Trước đây mỗi lần train lưu một bản chép đầy đủ của dữ liệu vào MLflow: 13 lần train là 13 bản giống hệt nhau, 59 MB. Giờ bước `load-data` lưu dữ liệu thành một version
**DVC** trên `s3://ml-data/dvc` ([ml/data_version.py](../../ml/data_version.py)):

- Dữ liệu được tách thành một file cho mỗi mốc thời gian. DVC đặt tên file theo mã băm của nội dung, nên mốc không đổi thì đã có sẵn trên kho và không tải lên lại.
- MLflow chỉ giữ một file con trỏ vài dòng, `dataset/training_frame.dvc`, và tag `data_version`. Từ con trỏ đó lấy lại được đúng dữ liệu của lần train:

```python
from ml import data_version
frame = data_version.pull(pointer, "s3://ml-data/dvc", endpoint)
```

Ba lần train liên tiếp, đo thật ([drift_retrain_v1.txt](evidence/drift_retrain_v1.txt) mục 4):

| Lần train | Dữ liệu | File của version | Tải lên |
|---|---|---|---|
| v13, 25/12/2026 | `ml_feat_v1`, 34 mốc, 680 000 dòng | 34 + 1 danh mục | 35 |
| Train lại do có drift, cùng ngày | `ml_drift_feat_v1`, 34 mốc, 680 000 dòng | 34 + 1 danh mục | **14** |
| Chạy lại trên cùng dữ liệu | như trên | như trên | **0** |

Hai bộ giống hệt nhau tới 08/09/2025, ngày bắt đầu drift. Vì vậy 21 mốc đầu đã có sẵn trên kho; chỉ 13 mốc sau đó và danh mục là mới. Không ai phải khai báo
mốc nào đã đổi: mã băm tự cho biết.
