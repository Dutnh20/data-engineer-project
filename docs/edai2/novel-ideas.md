# Hai ý tưởng mới EDAI-2 (T63, T64)

| Ý tưởng | Trạng thái | Bằng chứng |
|---|---|---|
| R56: cổng chất lượng RAG bằng Ragas (T63) | Xong ngày 2026-12-23 (k3d local, Jenkins local) | Mục 2, [evidence/ragas_gate_v1.txt](evidence/ragas_gate_v1.txt) |
| R57: thử nghiệm sự cố bằng Chaos Mesh (T64) | Xong ngày 2026-12-21 (k3d local) | Mục 1, [evidence/chaos_v1.txt](evidence/chaos_v1.txt) |

## 1. T64: thử nghiệm sự cố với Chaos Mesh (R57)

**Ý tưởng.** Hệ thống có nhiều lớp bảo vệ: 2 bản sao, tự rút pod hỏng, trả dữ liệu cũ khi cơ sở dữ liệu chậm. Chỉ đọc cấu hình thì
không biết chúng có tác dụng. Chaos Mesh cố ý gây lỗi thật trong lúc có tải, và mỗi lỗi được đo hai lần: tắt lớp bảo vệ và bật nó.

```bash
pip install -r loadtest/requirements.txt
bash infra/local/cluster.sh chaos       # cài Chaos Mesh, chạy E1-E4, gỡ; khoảng 7 phút, không cần LLM
bash infra/local/cluster.sh chaos e2    # chỉ một thí nghiệm
```

### Kết quả (2026-12-21)

| Lỗi gây ra | Lớp bảo vệ | Request lỗi khi không có | Request lỗi khi có | p95 khi có | Điều kiện đạt |
|---|---|---|---|---|---|
| E1: giết một pod `feature-mcp`, hai lần | 2 bản sao | 13,72% | **0,00%** | 10 ms | lỗi ≤ 1%, p95 ≤ 300 ms |
| E2: online store chậm thêm 2 giây | Trả giá trị đọc gần nhất, `stale: true` | 100% | **0,00%** | 530 ms | lỗi ≤ 1%, có câu trả lời `stale` |
| E3: một pod predictor mất mạng | 2 bản sao, tự rút pod hỏng | 40,05% | **0,08%** | 18 ms | lỗi ≤ 1%, mọi lỗi đều là `model_unavailable` |
| E4: rolling update | Pod mới chạy xong mới tắt pod cũ | 7,30% | **0,00%** | 11 ms | không lỗi nào |

Tải của E1, E2, E4: Locust 20 người dùng qua `https://api.edai.localhost`, 400–1 400 request mỗi lượt. E3: 10 luồng gọi
`ml_predict_purchase` liên tục trong 40 giây.

- **E2** không giữ được SLA 300 ms: service chờ hết hạn đọc 0,5 giây rồi mới trả dữ liệu cũ. Bản lưu chỉ có những khách hàng mà pod đó
  đã đọc trước đây; khách khác vẫn nhận 503. Thí nghiệm dùng 20 khách hàng và 20 đoạn tài liệu đã được đọc trước.
- **E3** khi không có bảo vệ: mọi lời gọi sau khi mất mạng đều lỗi, nhưng đều là lỗi có kiểu, nên agent nói rõ là không dự đoán được.

### Lỗi thật tìm được

**Rolling update qua NGINX vẫn mất 1–4 request trong khoảng 1 100.** T39 không thấy vì khi đó đo thẳng tới service. Nguyên nhân: mỗi lần
danh sách pod đổi, NGINX nạp lại cấu hình và đóng ngay các kết nối đang rảnh; request gửi đúng lúc đó bị mất, và NGINX không ghi lỗi nào.
[nginx-ingress.yaml](../../infra/helm/values/nginx-ingress.yaml) nay đặt `keepalive_min_timeout 10s` để giữ kết nối rảnh thêm 10 giây.

Sau khi sửa: 0 lỗi ở hai trong ba lần đo. Lần còn lại mất 1/1 147 request, lúc máy đang thiếu RAM (p95 210 ms thay vì 11 ms); lần đó chưa
ghi loại lỗi nên chưa rõ nguyên nhân. Script nay in loại lỗi.

### Cách chạy an toàn

- Chaos Mesh chỉ được cài trong lúc thử: `chaos-daemon` chạy với quyền cao nhất trên node.
- Bộ lọc namespace chỉ cho tác động `mcp` và `kserve-models` ([chaos-mesh.yaml](../../infra/helm/values/chaos-mesh.yaml)).
- [chaos_check.sh](../../loadtest/chaos_check.sh) chờ Chaos Mesh báo `AllInjected` mới tính là đã gây lỗi, và trả mọi cấu hình về như cũ
  khi kết thúc, kể cả khi bị ngắt giữa chừng.
- Khai báo thí nghiệm: [infra/k8s/chaos/](../../infra/k8s/chaos/).

### Giới hạn

- Kế hoạch ban đầu cho E3 là cắt kết nối bằng HTTPChaos. Kernel WSL2 6.18 không có `ebtables` kiểu cũ mà HTTPChaos cần, nên thay bằng mất
  mạng hoàn toàn. Lỗi này nặng hơn: lời gọi bị treo thay vì báo lỗi ngay.
- Thiếu RAM làm sai số đo. Trước khi chạy cần tạm dừng monitoring và agent, nên không có ảnh Grafana cho từng thí nghiệm.

## 2. T63: cổng chất lượng RAG bằng Ragas (R56)

**Ý tưởng.** Task `validate` của DAG RAG chỉ kiểm tài liệu đúng có nằm trong top-5 không (recall@5 theo tài liệu). Nó không kiểm đoạn
được lấy ra có chứa câu trả lời không, và cũng không kiểm câu trả lời của LLM có bám ngữ cảnh không. Một thay đổi chunking có thể làm
agent trả lời sai mà CI vẫn xanh. Cổng Ragas chấm thật từng câu hỏi mẫu sau mỗi lần deploy index mới, và chặn nếu điểm tụt.

```mermaid
flowchart LR
  jenkins[Jenkins rag-pipeline] -->|"1. Job rag-eval sau smoke"| job[Job rag-eval<br/>namespace ci]
  minio[(MinIO rag-raw<br/>bộ golden, kiểm SHA256)] -->|"2. 50 câu hỏi + đáp án"| job
  job -->|"3. rag_search_chunks top-5"| mcpgw[MCP gateway] --> rag[rag-mcp]
  job -->|"4. sinh câu trả lời + chấm"| llmgw[LLM gateway] --> vllm[vLLM Qwen3-4B]
  job -->|"5. thoát 0 / 1"| jenkins
```

- Truy xuất đi đúng đường của agent: MCP gateway, danh tính `rag-eval`, chỉ được gọi `rag_search_chunks`. `tools/list` chỉ thấy tool
  này; gọi `feature_get_user_features` bị gateway từ chối.
- Câu trả lời sinh từ top-5 qua `edai-chat`. Giám khảo của Ragas 0.4.4 cũng là model đó, qua LLM gateway với client `ragas`.
  NetworkPolicy của Job chỉ cho tới địa chỉ nội bộ, nên câu hỏi và tài liệu không ra khỏi máy. Thống kê sử dụng của Ragas đã tắt.
- **Cổng** ([gate.py](../../pipelines/rag/eval/gate.py)): faithfulness và context recall trung bình không được thấp hơn
  [baseline](../../pipelines/rag/eval/baseline.json) quá 0,05, và không quá 10 % câu không chấm được. Cổng trượt thì `post` của
  Jenkins trả image cũ và chạy lại DAG, như mọi lỗi khác sau bước deploy.
- Chấm cả 50 câu golden, khoảng 65–85 giây. Nếu chấm 25 câu, mỗi câu chiếm 0,04 điểm, nên chỉ hai câu giám khảo chấm lệch là đủ vượt
  ngưỡng. Context precision không chấm: nó gọi giám khảo một lần cho mỗi chunk, làm cổng chậm gấp đôi mà không được gác.

```bash
bash infra/local/cluster.sh rag-eval   # một lần: khoá Vault, user MinIO chỉ đọc, quyền Jenkins, Secret + NetworkPolicy của Job
```

### Kết quả (2026-12-23)

Thử trước, ngoài CI: corpus v1, cùng model embedding và code chunking của pipeline, truy xuất top-5 bằng cosine.

| Cấu hình chunk | Số chunk | Recall@5 theo tài liệu | Đáp án nằm trong top-5 | Faithfulness | Context recall |
|---|---|---|---|---|---|
| 256 token, overlap 32 (đang dùng) | 444 | 1,00 | 1,00 | 0,99 / 1,00 (2 lần) | 1,00 |
| 128 / 16 | 444 | 1,00 | 1,00 | | |
| 64 / 8 | 651 | 1,00 | 1,00 | | |
| 32 / 4 | 1 085 | 1,00 | 1,00 | | |
| 16 / 2 | 2 115 | 0,96 | 0,86 | 0,82 | 0,76 |

Kế hoạch ban đầu chọn chunk 64 token làm cấu hình xấu. Đo thì 64 token vẫn hoàn hảo: mỗi mục `##` của corpus ngắn, và chunk nào cũng
mở đầu bằng "tiêu đề - mục". Phải xuống 16 token thì đáp án mới rơi khỏi top-5, trong khi recall@5 theo tài liệu vẫn qua ngưỡng 0,9
của `validate`. Đó chính là loại lỗi cổng này phải bắt.

Trong CI ([jenkins_rag_pipeline_v1.txt](evidence/jenkins_rag_pipeline_v1.txt) là T53; T63 ở [ragas_gate_v1.txt](evidence/ragas_gate_v1.txt)):

| Build | Commit | DAG + `validate` | Cổng Ragas | Kết quả |
|---|---|---|---|---|
| 3 | Thêm cổng (256/32) | 444 chunk, recall@5 1,0 | faithfulness 1,0, context recall 1,0 | Xanh |
| 4 | Chunk 16/2, cố ý xấu | 2 115 chunk, recall@5 0,96: qua | faithfulness 0,78, context recall 0,76: **trượt** | Jenkins trả image cũ, chạy lại DAG: 444 chunk |
| 5 | Revert về 256/32 | 444 chunk, recall@5 1,0 | faithfulness 1,0, context recall 1,0 | Xanh |

Hai metric bổ sung cho nhau. Với chunk 16 token (thử ngoài CI):
- "Sản phẩm electronics của thương hiệu SyntheticBrand-00 được bảo hành bao lâu?": ngữ cảnh không còn đáp án, model tự trả lời
  "24 tháng" (đúng là 12 tháng). Faithfulness 0 bắt được câu bịa này.
- Câu cùng dạng cho hàng fashion: model trả lời "2 tháng" (đúng là 1 tháng) theo một chunk lạc. Câu trả lời bám ngữ cảnh nên
  faithfulness vẫn 1; context recall 0 mới bắt được.

### Giới hạn

- Giám khảo là model 4B chạy local. Điểm tuyệt đối không so được với giám khảo lớn hơn; cổng chỉ so với baseline đo bằng cùng giám khảo.
- Chưa đẩy điểm lên PushGateway và chưa có panel Grafana "RAG quality": monitoring đang tắt vì thiếu RAM.
- Image `rag-eval` nặng 1,4 GB (Ragas kéo theo langchain, datasets, pandas). Chạy lần đầu trên máy dev làm ổ D: gần đầy.
