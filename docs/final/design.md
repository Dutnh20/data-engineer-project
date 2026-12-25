# Design pattern và thiết kế mức thấp của phần ML (sheet final, F55, F56)

| Mục | Kết quả |
|---|---|
| F55 Design pattern | 5 pattern đang chạy trong code, mỗi pattern có chỗ dùng và lý do dùng |
| F56 Low-level ML design | 5 lớp chính của phần ML, nối với file đang thực thi từng lớp |

## 1. Design pattern

### 1.1 Factory: mọi Web API được tạo từ một khuôn

[`create_app`](../../services/common/edai_service/app.py) dựng một FastAPI đã có sẵn probe `/healthz`, `/readyz`, metric, log JSON, trace và
endpoint MCP. Mỗi service có hàm `build()` gọi nó rồi thêm route của mình.

```python
def build(settings: Settings | None = None, store: Any = None) -> FastAPI:   # services/ml-mcp/app/main.py
    ...
    app = create_app(settings, mcp_server=mcp, lifespan=lifespan)

    @app.get("/v1/customers/{customer_id}/purchase-propensity")
    ...
```

**Vì sao:** năm service có cùng cách khởi động, cùng tên metric, cùng probe. `drift-api` được thêm sau cùng mà không phải viết lại phần nào trong
số đó. Test tạo một app mới cho mỗi ca, không dùng chung trạng thái.

### 1.2 Dependency injection: thứ nặng được đưa từ ngoài vào

`run_pipeline` của [DP2](../../spark_jobs/dp2_bronze_to_silver.py) và [DP3](../../spark_jobs/dp3_silver_to_gold.py) không tự tạo kết nối S3 hay Spark.

```python
def run_pipeline(bronze, silver, *, bronze_version, silver_version, out, spark_factory):
    ...
    existing = published_report(silver, silver_version, identity)
    if existing is not None:
        return report            # đã có kết quả: chưa hề bật Spark
    spark = spark_factory()
```

**Vì sao:** Spark chỉ được bật khi thật sự cần, nên chạy lại một version đã công bố không phải khởi động JVM. Test đưa vào store giả và kiểm được
cả các nhánh lỗi mà không cần MinIO. `build(settings, store)` của các Web API dùng cùng cách này.

### 1.3 Repository: một lớp duy nhất biết cách nói chuyện với S3

[`S3Store`](../../spark_jobs/snapshot_store.py) có `read`, `write(if_absent)`, `head`, `listing`. Các pipeline chỉ gọi những hàm này.

**Vì sao:** quy tắc "mỗi version chỉ công bố một lần" nằm ở đúng một chỗ, `write(if_absent=True)` (header `If-None-Match`). Hai lượt chạy cùng lúc thì
một lượt thua thay vì ghi đè nhau.

### 1.4 Decorator: thêm metric mà không sửa từng tool

[`EdaiMCPServer.call_tool`](../../services/common/edai_service/mcp.py) bọc hàm gốc của SDK: đo thời gian, đếm lượt gọi theo agent, phân loại lỗi, rồi trả
nguyên kết quả.

```python
async def call_tool(self, name, arguments, context=None):
    start = time.perf_counter()
    try:
        result = await super().call_tool(name, arguments, context)
    except Exception as exc:
        TOOL_ERRORS.labels(tool, classify(exc)).inc()
        raise
    TOOL_CALLS.labels(self.name, name, caller, "ok").inc()
    return result
```

**Vì sao:** tool mới chỉ cần viết phần việc của nó. Không ai quên gắn metric được.

### 1.5 Publish/subscribe: model không biết ai đang đọc kết quả của nó

KServe ghi mỗi lượt dự đoán thành sự kiện vào broker; [Trigger](../../infra/k8s/ml/drift-events.yaml) chuyển sự kiện tới `drift-api`.

**Vì sao:** `drift-api` hỏng hay chậm thì dự đoán vẫn chạy bình thường. Muốn thêm một bên đọc khác thì thêm một Trigger, không sửa model.

## 2. Thiết kế mức thấp của phần ML

Phần ML có 5 việc chính. Ba việc đầu không giữ trạng thái giữa các lần gọi, nên trong code chúng là **module gồm các hàm** chứ không phải lớp: một lớp không
có thuộc tính chỉ thêm một tầng gọi. Hai việc sau có trạng thái và là lớp thật. Bản thiết kế dưới đây viết cả 5 theo cùng một dạng.

```mermaid
classDiagram
    class TrainingDataService {
        +read_labels(version, horizon) DataFrame
        +open_store(feat_version) FeatureStore
        +require_features(frame, names) None
        +load_frame(feat_version, horizon) DataFrame
        +push(frame) DataVersion
    }
    class SplitService {
        +split_by_time(frame, fractions, gap) tuple
        +describe(frame) dict
    }
    class TrainerService {
        +write_shards(train, validation, world) None
        +fit(train, validation, params, nodes) Model
        +evaluate(model, frame, prior) dict
        +promote(version, min_auc) dict
    }
    class PurchaseModel {
        +version str
        +load() bool
        +predict(payload) dict
    }
    class DriftMonitor {
        +reference dict
        +add(columns) None
        +psi() dict
    }
    TrainingDataService --> SplitService : khung dữ liệu
    SplitService --> TrainerService : train, validation, test
    TrainerService --> PurchaseModel : version production
    TrainerService --> DriftMonitor : phân phối tham chiếu
    PurchaseModel --> DriftMonitor : input và output mỗi lượt dự đoán
```

### 2.1 TrainingDataService: dữ liệu đúng thời điểm

Code: [ml/training.py](../../ml/training.py), [ml/data_version.py](../../ml/data_version.py).

```python
class TrainingDataService:
    def read_labels(self, version: str, horizon: timedelta) -> tuple[DataFrame, dict]: ...
    def open_store(self, feat_version: str) -> tuple[FeatureStore, str]: ...
    def require_features(self, frame: DataFrame, names: list[str]) -> None: ...
    def load_frame(self, feat_version: str, horizon: timedelta) -> tuple[DataFrame, dict]: ...
    def push(self, frame: DataFrame, remote: str) -> dict: ...
```

- `read_labels` từ chối bảng nhãn có cửa sổ khác với cửa sổ của model, hoặc có hai nhãn cho cùng khách và cùng mốc.
- `load_frame` ghép theo thời điểm: tại mốc `t` chỉ thấy feature đã có trước `t`.
- `require_features` báo lỗi khi một dòng nhãn không tìm được feature. Nếu bỏ qua, model sẽ học trên những dòng toàn giá trị thiếu.
- `push` lưu bản dữ liệu vừa đọc thành một version DVC; chỉ phần đã đổi được tải lên.

### 2.2 SplitService: không để lộ tương lai

Code: [ml/training.py](../../ml/training.py).

```python
class SplitService:
    def split_by_time(self, frame: DataFrame, fractions=(0.7, 0.15), gap=timedelta(days=7)) -> tuple[DataFrame, DataFrame, DataFrame]: ...
    def describe(self, frame: DataFrame) -> dict: ...
```

Nhãn của mốc `t` tính từ `(t, t + 7 ngày]`. Dòng nào có cửa sổ nhãn lấn sang tập sau thì bị bỏ, nên không nhãn nào của tập train được tính từ thời gian
của tập validation hay test.

### 2.3 TrainerService: train nhiều node, chấm điểm, xét lên production

Code: [ml/distributed.py](../../ml/distributed.py), [ml/training.py](../../ml/training.py), [ml/promotion.py](../../ml/promotion.py).

```python
class TrainerService:
    def write_shards(self, train: DataFrame, validation: DataFrame, params: dict, world: int) -> None: ...
    def fit(self, train: DataFrame, validation: DataFrame, params: dict, nodes: int = 2) -> XGBClassifier: ...
    def evaluate(self, model: XGBClassifier, frame: DataFrame, prior: float) -> dict: ...
    def promote(self, version: str, min_auc: float) -> dict: ...
```

- Mỗi node chỉ đọc phần dữ liệu của mình; các node trao đổi histogram, không trao đổi dòng dữ liệu.
- `promote` chỉ chuyển alias `production` khi model mới có AUC đủ cao, tốt hơn đoán theo tỷ lệ trung bình và không kém bản production hiện tại.

### 2.4 PurchaseModel: phục vụ dự đoán

Code: lớp `PurchaseModel` trong [ml/serving/predictor.py](../../ml/serving/predictor.py), chạy trong KServe.

```python
class PurchaseModel(kserve.Model):
    def load(self) -> bool: ...
    def predict(self, payload: dict) -> dict: ...
```

Feature đi theo tên, không theo vị trí. Tên lạ hoặc giá trị không phải số bị từ chối với mã 400, nên sai lệch tên feature giữa hai bên lộ ra ngay thay vì cho
ra dự đoán sai. Mỗi câu trả lời kèm `model_version`.

### 2.5 DriftMonitor: phát hiện dữ liệu đã đổi mà không cần nhãn

Code: lớp `LiveWindow` trong [services/drift-api/app/main.py](../../services/drift-api/app/main.py), công thức trong [ml/drift.py](../../ml/drift.py).

```python
class LiveWindow:
    def add(self, columns: dict[str, list[float]]) -> None: ...
    def psi(self) -> dict[str, float]: ...
```

Giữ 2000 dòng gần nhất của từng feature và của chính dự đoán, so với phân phối trên tập test của model đang chạy bằng PSI. Công thức chỉ nằm ở một file, nên
pipeline train, `drift-api` và DAG kiểm tra định kỳ không thể tính ra ba kết quả khác nhau.
