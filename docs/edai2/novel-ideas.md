# Hai ý tưởng mới EDAI-2 (T63, T64)

| Ý tưởng | Trạng thái | Bằng chứng |
|---|---|---|
| R56: cổng chất lượng RAG bằng Ragas (T63) | Chưa làm: chờ LLM gateway (T29) và Jenkins (T53) | |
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
