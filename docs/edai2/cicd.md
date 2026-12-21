# CI/CD bằng Jenkins (EDAI-2, R33–R36)

Mỗi pipeline của rubric là một Jenkinsfile trong [jenkins/](../../jenkins/). Jenkins, danh sách plugin và job đều cấu hình bằng code,
dùng chung một bộ file cho máy dev và VM: [infra/ansible/roles/jenkins/files/](../../infra/ansible/roles/jenkins/files/).

## 1. Chạy trên máy dev

```bash
bash infra/local/cluster.sh jenkins     # khoảng 1 phút; chạy lại được, mỗi lần cấp lại khoá đọc Vault
```

UI ở `http://localhost:8088`, user `admin`, mật khẩu trong Vault `secret/edai/jenkins/admin`. Dừng bằng
`docker compose -p edai-ci stop`.

```mermaid
flowchart LR
  git[(Lịch sử commit<br/>.git, chỉ đọc)] -->|"1. quét mỗi 2 phút"| jenkins[Jenkins]
  vault[Vault] -->|"2. secret, che trong log"| jenkins
  jenkins -->|"3. image, tag = commit"| registry[Registry<br/>localhost:5000]
  jenkins -->|"4. deploy bằng ServiceAccount<br/>jenkins-deployer"| k8s[Cluster k3d]
  registry -->|"5. node kéo image"| k8s
```

| Phần | Máy dev | VM (T05) |
|---|---|---|
| Nguồn code | Thư mục `.git` của máy, gắn chỉ đọc, nhánh đang làm việc | GitHub, nhánh `main` |
| Vault | Trong cluster, qua NodePort chỉ mở trong mạng Docker | Cùng VM |
| Registry | Container `registry:3` | Chưa cấu hình (ECR) |
| Trạng thái | Đã chạy | Chưa chạy: role mới qua syntax-check, còn thiếu biến Vault, registry và kubeconfig |

## 2. Secret và quyền

- Jenkins đăng nhập Vault bằng AppRole, chỉ đọc được `secret/edai/jenkins/*`. Token sống 20 phút, khoá AppRole 30 ngày.
  Khoá này và mật khẩu admin nằm ở `~/.edai/jenkins.env` (ngoài repo).
- Pipeline đọc secret lúc chạy bằng `withVault`; giá trị hiện trong log là `****`.
- Deploy bằng ServiceAccount [jenkins-deployer](../../infra/k8s/ci/jenkins-deployer.yaml), chỉ có quyền ở namespace có RoleBinding.
- Jenkins dùng Docker socket của máy, tức là ai sửa được Jenkinsfile thì có quyền ngang root trên máy đó. Vì vậy UI chỉ mở ở
  `127.0.0.1` (máy dev) hoặc IP nội bộ (VM), và không build code từ nguồn lạ.

## 3. Các pipeline

| Job | Rubric | Trạng thái |
|---|---|---|
| `base-check` | Nền cho R33–R36 | Chạy xanh: [jenkins_base_v1.txt](evidence/jenkins_base_v1.txt) |

Job chỉ chạy khi commit đụng tới đường dẫn của nó (danh sách trong
[jenkins.yaml](../../infra/ansible/roles/jenkins/files/jenkins.yaml)). Bước dùng chung nằm ở
[common.groovy](../../jenkins/common.groovy).

## 4. Lỗi đã gặp

| Hiện tượng | Nguyên nhân | Cách xử lý |
|---|---|---|
| Checkout báo `detected dubious ownership in repository at '/repo.git'` | `.git` gắn vào thuộc uid khác. Git không chuyển cấu hình `GIT_CONFIG_*` cho tiến trình con | Khai báo `safe.directory` trong `/etc/gitconfig` |
| Bước kiểm quyền không bao giờ trượt | Trong bash, `! lệnh && echo` không làm script dừng khi sai | Hàm `expect` so kết quả và `exit 1`; đã thử với kỳ vọng sai |
