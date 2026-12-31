# CI/CD của DP1, DP2, DP3 và drift-api (sheet final, F29–F31, F34)

| Mục | Job Jenkins | Kết quả |
|---|---|---|
| F29–F31 CI/CD cho DP1, DP2, DP3 | `dp1`, `dp2`, `dp3` | Cả ba xanh ngay lần chạy đầu; đã thử rollback |
| F34 CI/CD cho Web API phát hiện drift, nhận sự kiện qua Knative Eventing | `drift-api` | Xanh; đã thử rollback |
| F51 Deploy model mới qua A/B | `ml-model` | Xanh: train → A/B 80/20 → thay v13 bằng v17 → gọi `drift-api` ([mesh_ab.md](mesh_ab.md)) |

Số đo và log: [jenkins_final_v1.txt](evidence/jenkins_final_v1.txt). Cách Jenkins lấy secret, quyền deploy và các job khác: [edai2/cicd.md](../edai2/cicd.md).
Commit đụng tới file của job nào thì chỉ job đó chạy ([jenkins.yaml](../../infra/ansible/roles/jenkins/files/jenkins.yaml)).

## 1. Ba pipeline dữ liệu

Một file [data-pipeline.Jenkinsfile](../../jenkins/data-pipeline.Jenkinsfile) cho cả ba job; tên job là tên pipeline.

```mermaid
flowchart LR
  git[(commit)] -->|1| build["Build image<br/>tag = commit"]
  build -->|2| test["Test trong image vừa build<br/>và test DAG"]
  test -->|"3. đổi Variable edai_dp#_image"| run["Chạy DAG thật<br/>ghi ra version ci_…"]
  run -->|"4. validate của DAG đạt"| ok["Giữ image mới<br/>xóa version thử"]
  run -->|"4. trượt"| back["Trả image cũ<br/>xóa version thử"]
```

- **Vì sao chạy DAG thật:** unit test không thấy lỗi về quyền, mạng hay đường dẫn MinIO. DAG ghi ra version riêng `ci_<commit>_<build>` nên dữ liệu đang dùng
  không bị đụng tới, và task `validate` của chính DAG là cổng chất lượng.
- **Mỗi pipeline một image riêng** (`edai_dp1_image`, `edai_dp2_image`, `edai_dp3_image`): job này trượt không kéo pipeline kia về bản cũ.
- **Rollback đã thử** ở `dp3`: cho DAG đọc một bản Gold không tồn tại. DAG trượt, Jenkins trả lại image cũ và không để lại file nào.

## 2. drift-api

[drift-api.Jenkinsfile](../../jenkins/drift-api.Jenkinsfile):

| Stage | Làm gì | Trượt thì |
|---|---|---|
| Profile | Lấy phân phối lúc train của model đang mang alias `production` trong MLflow, đóng vào image | Dừng, chưa deploy |
| Test | 45 test, coverage phải ≥ 90% (đang 100%), chạy trong image vừa build | Dừng, chưa deploy |
| Deploy | `helm upgrade --atomic` | Helm tự trả bản cũ |
| Smoke | Gọi model 20 lần, phải thấy đủ 40 sự kiện tới `drift-api` qua KServe logger → Knative broker → Trigger | `helm rollback` |

Tag của image có cả version model (`<commit>-v13`), vì cùng một commit mà model khác thì profile cũng khác. Job `ml-model` gọi job này sau khi thay model.

**Rollback đã thử:** tắt bộ chuyển sự kiện của Knative. Smoke thấy 0/40 sự kiện, Jenkins trả bản cũ sau 7 giây.

## 3. Lỗi thật mà CI tìm ra

| Lỗi | Nguyên nhân | Sửa |
|---|---|---|
| **Rollback kẹt 5 phút, không tạo được pod** | Bản chart mới thêm ServiceAccount. Rollback thì Helm xóa nó, nhưng Kubernetes vẫn giữ tên đó trong trường cũ `spec.serviceAccount` của pod | Giữ lại ServiceAccount (`helm.sh/resource-policy: keep`, [security.yaml](../../helm/mcp-server/templates/security.yaml)). Thử lại: 16 giây |
| Smoke báo lỗi dù bản mới chạy tốt | Sau `helm --wait`, pod cũ còn phục vụ vài giây: script hỏi trúng nó, hoặc sự kiện vào nó nên đếm thiếu | Chờ pod cũ tắt hẳn rồi mới kiểm ([drift-smoke.sh](../../jenkins/drift-smoke.sh)). Đổi bản 6 lần: 6/6 đạt |
| `ml-model` không deploy được dù A/B đã đạt | Chart KServe giới hạn controller ở 0,1 CPU. Máy bận thì nó khởi động lại và webhook biến mất | Nâng lên 1 CPU ([kserve.yaml](../../infra/helm/values/kserve.yaml)) |

Lỗi thứ nhất nằm ở chart dùng chung. Sau khi sửa, ba MCP server còn lại cũng đã rollback về bản chart cũ mà không kẹt.

Cổng A/B cũng đã chặn một lần: máy nghẽn làm 43/400 request quá giờ, Jenkins không deploy và giữ model cũ.
