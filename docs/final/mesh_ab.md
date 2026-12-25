# Service mesh và A/B test hai version model (sheet final, F51, F52, F54)

| Mục | Kết quả |
|---|---|
| F54 Quyền gọi giữa các service bằng service mesh | Istio ambient. Chỉ `ml-mcp` gọi được model, chỉ hai lệnh; 6/6 ca kiểm đúng ([mesh_authorization_v1.txt](evidence/mesh_authorization_v1.txt)) |
| F51 Chia request cho hai InferenceService, deploy bằng CI/CD | v12 nhận 78%, v13 nhận 22% khi đặt 80/20 ([model_ab_v1.txt](evidence/model_ab_v1.txt)). Trong Jenkins: v13 80,2%, v17 19,8%, rồi v17 thay v13 ([jenkins_final_v1.txt](evidence/jenkins_final_v1.txt)) |
| F52 Dashboard so hai version | [edai-model-ab-dashboard.json](../../infra/k8s/monitoring/edai-model-ab-dashboard.json), ảnh ở mục 2 |

```mermaid
flowchart LR
  mcp[ml-mcp] -->|"1. mTLS, danh tính ServiceAccount ml-mcp"| wp[waypoint<br/>Istio]
  wp -->|"2a. 80%"| a[InferenceService A<br/>version đang phục vụ]
  wp -->|"2b. 20%, chỉ lúc thử"| b[InferenceService B<br/>version mới]
  prom[Prometheus] -->|"3. số request, lỗi, độ trễ theo version"| wp
```

## 1. Service mesh: ai được gọi model

Trước đây model tin mọi lời gọi tới từ namespace `mcp`: NetworkPolicy chỉ biết namespace và địa chỉ IP. Bây giờ mỗi service có ServiceAccount riêng,
và mesh kiểm danh tính đó bằng chứng chỉ mTLS ở hai lớp ([model-mesh.yaml](../../infra/k8s/ml/model-mesh.yaml)):

| Lớp | Chỗ kiểm | Luật | Bị từ chối thì |
|---|---|---|---|
| Lớp 7 `model-callers` | waypoint | Chỉ `mcp/ml-mcp`, chỉ `POST …:predict` và `POST …:explain` | 403 |
| Lớp 4 `only-through-waypoint` | ztunnel ở node | Pod model chỉ nhận kết nối từ waypoint, nên gọi thẳng IP của pod cũng không vào được | Kết nối bị ngắt |

Dùng kiểu **ambient** thay vì sidecar vì RAM: cả mesh tốn khoảng 270 MB, còn sidecar thêm một proxy vào mỗi pod. Chỉ namespace `kserve-models` và pod
`ml-mcp` tham gia mesh; các service khác không đổi.

Kiểm lại: `bash loadtest/mesh_check.sh`.

## 2. A/B test trước khi thay model

[ml-model.Jenkinsfile](../../jenkins/ml-model.Jenkinsfile) không thay thẳng model đang phục vụ:

1. Dựng version mới thành InferenceService thứ hai và cho nó 20% request ([model-ab.sh](../../jenkins/model-ab.sh) `start`).
2. Gửi 400 request thật qua `ml-mcp`, 10 request/giây, rồi so hai version ([ml/model_ab.py](../../ml/model_ab.py)).
3. Đạt thì version mới thành A. Không đạt thì job dừng, A không bị đụng tới.
4. Luôn trả 100% request về A và xóa B, kể cả khi job bị hủy.

| Điều kiện để đạt | Giới hạn | Đo được với v13 |
|---|---|---|
| Request lỗi | ≤ 1% | 0 / 400 |
| Tỷ lệ request của version mới | 20% ± 10 điểm | 21,75% |
| Độ trễ p95 | ≤ 1,5 × bản cũ + 50 ms | 11,0 ms (v12: 14,5 ms) |
| Xác suất trung bình | lệch ≤ 0,1 | 0,2141 (v12: 0,2067) |

Phép thử này **không** nói model nào đoán đúng hơn, vì 7 ngày sau mới biết khách có mua không. Chất lượng trên dữ liệu có nhãn đã được cổng promotion
kiểm ở bước trước ([ml/promotion.py](../../ml/promotion.py)).

![Hai version cùng nhận request, so tỷ lệ request, lỗi, độ trễ và phân phối xác suất](evidence/model_ab_dashboard_v1.png)

Ảnh chứng minh: cùng một lúc có hai version nhận request, và dashboard tách được số đo của từng version.

Phép thử cũng biết nói không: khi trọng số thật là 50/50 mà khai 20% thì nó báo sai tỷ lệ và thoát mã 1.
