# Sổ Tay Khẩn Cấp: Cách Thay Đổi Máy Master Hoặc Đổi Máy Worker Bất Kỳ

Tài liệu này hướng dẫn từng bước khi nhóm cần **đổi máy Worker khác**, **đổi laptop Master khác (Windows hoặc Ubuntu)**, hoặc khi **IP Tailscale của máy bị thay đổi** trước giờ bảo vệ.

---

## 0. Cấu Hình Cụm Hiện Tại Đang Chạy Sống (`100% HEALTHY`)

| Vai trò | Máy hiện tại | IP Tailscale | User SSH | Ghi chú |
| :--- | :--- | :--- | :--- | :--- |
| **Master Node** | Laptop Windows hiện tại (+ WSL2 Ubuntu) | `100.105.247.90` | `ict14` (local) | Chạy `NameNode` (`:9000/:9870`), `Spark Master` (`:7077/:8080`), `Web UI` (`:8765`) + cầu nối `wsl_tailscale_bridge.py` |
| **Worker 1** | `worker-trang` | `100.108.154.119` | `user` | Chạy `DataNode` (`:9866`) + `Spark Worker 1` |
| **Worker 2** | `worker-hai` | `100.101.213.97` | `nephis3` | Chạy `DataNode` (`:9876`) + `Spark Worker 2` |

Mọi thông số IP và User SSH của cả cụm chỉ nằm gọn trong **1 file duy nhất**: `infra/ubuntu/cluster.env`.

---

## Tình Huống 1: Thay Đổi 1 Hoặc Cả 2 Máy Worker (Giữ Nguyên Máy Master)

*Ví dụ: Máy `213.97` bị tắt/hỏng, bạn muốn thay bằng một máy Ubuntu khác (VD `worker-quang` `100.125.187.91`, user `quang`).*

### Bước 1: Đưa máy Worker mới vào chung mạng Tailscale
Trên máy Ubuntu Worker mới:
```bash
curl -fsSL https://tailscale.com/install.sh | sh
sudo tailscale up
tailscale ip -4
sudo apt-get update && sudo apt-get install -y openssh-server
```
*(Nếu bạn của bạn dùng tài khoản Tailscale riêng thì bấm **Share** máy đó sang tài khoản Tailscale của máy Master).*

### Bước 2: Cấp khóa SSH tự động từ Máy Master sang Worker mới
Mở terminal Ubuntu trên Máy Master (nếu Master là Windows thì gõ `wsl -d Ubuntu`):
```bash
ssh-copy-id <user_moi>@<ip_tailscale_worker_moi>
```
*(Nhập mật khẩu của máy Worker mới đúng 1 lần duy nhất).*

> **Lưu ý nếu tài khoản trên máy Worker mới cần mật khẩu khi gõ `sudo`:**  
> Trên máy Worker mới, chạy 1 dòng sau để script tự động cài đặt từ xa không bị hỏi lại mật khẩu `sudo`:
> ```bash
> echo "$USER ALL=(ALL) NOPASSWD:ALL" | sudo tee /etc/sudoers.d/99-tfidf-cluster
> ```

### Bước 3: Sửa IP & User trong `infra/ubuntu/cluster.env`
Trên Máy Master, mở file `infra/ubuntu/cluster.env` (cả ở thư mục Windows lẫn `/opt/DS_Hadoop_Spark_TFIDF/infra/ubuntu/cluster.env` nếu dùng WSL2), sửa đúng dòng của Worker vừa thay:
```dotenv
# Nếu thay Worker 1:
WORKER1_IP="100.x.x.x"
WORKER1_HOSTNAME="worker-moi-1"
WORKER1_SSH_USER="ten_user_1"

# Nếu thay Worker 2:
WORKER2_IP="100.y.y.y"
WORKER2_HOSTNAME="worker-moi-2"
WORKER2_SSH_USER="ten_user_2"
```

### Bước 4: Đẩy cài đặt và bật lại cụm
Trên terminal Ubuntu của Máy Master:
```bash
cd /opt/DS_Hadoop_Spark_TFIDF
./infra/ubuntu/cluster_ctl.sh stop
./infra/ubuntu/cluster_ctl.sh deploy
./infra/ubuntu/cluster_ctl.sh start
./infra/ubuntu/cluster_ctl.sh status
```
Mở `http://localhost:9870` và `http://localhost:8080` thấy báo **`Live Nodes: 2`** và **`Workers: 2 ALIVE`** là xong!

---

## Tình Huống 2A: Thay Đổi Máy Master Sang Một Laptop Windows Khác

*Ví dụ: Hôm bảo vệ dùng laptop Windows của một bạn khác trong nhóm cắm máy chiếu làm Master.*

1. **Trên laptop Windows mới:**
   - Cài **Tailscale for Windows** và đăng nhập vào cùng mạng Tailscale $\rightarrow$ xem IP `100.a.b.c` bằng lệnh:
     ```powershell
     & "C:\Program Files\Tailscale\tailscale.exe" ip -4
     ```
   - Đảm bảo máy Windows mới có **Python 3** và **WSL2 Ubuntu** (`wsl --install -d Ubuntu`).
   - Clone repo dự án về máy Windows mới.

2. **Tạo khóa SSH trên WSL2 Ubuntu của laptop Windows mới và đẩy sang 2 máy Worker (`154.119` & `213.97`):**
   ```powershell
   wsl -d Ubuntu
   ```
   Bên trong WSL2 Ubuntu:
   ```bash
   ssh-keygen -t ed25519 -N "" -f ~/.ssh/id_ed25519
   ssh-copy-id user@100.108.154.119
   ssh-copy-id nephis3@100.101.213.97
   sudo apt-get update && sudo apt-get install -y socat rsync
   ```

3. **Cập nhật `MASTER_IP` trong `infra/ubuntu/cluster.env`:**
   ```bash
   cp infra/ubuntu/cluster.env.example infra/ubuntu/cluster.env
   nano infra/ubuntu/cluster.env
   ```
   Điền IP Tailscale mới của laptop Windows vào `MASTER_IP="100.a.b.c"`, cùng IP/User của 2 máy Worker:
   - `WORKER1_IP="100.108.154.119"`, `WORKER1_SSH_USER="user"`
   - `WORKER2_IP="100.101.213.97"`, `WORKER2_SSH_USER="nephis3"`

4. **Cài đặt Master mới, đồng bộ `clusterID` HDFS và bật toàn cụm:**
   Trong WSL2 Ubuntu:
   ```bash
   ./infra/ubuntu/cluster_ctl.sh deploy
   # RẤT QUAN TRỌNG KHI ĐỔI MÁY MASTER: Đồng bộ lại clusterID giữa NameNode mới và 2 DataNode cũ!
   ./infra/ubuntu/cluster_ctl.sh reset-hdfs
   ```
   Sau đó ra ngoài **Windows PowerShell** chạy script 1 chạm:
   ```powershell
   .\infra\ubuntu\start_windows_master.ps1
   ```
   *(Script này tự bật cầu nối `wsl_tailscale_bridge.py`, gắn IP Tailscale vào WSL2 và khởi động toàn bộ 3 máy!).*

---

## Tình Huống 2B: Thay Đổi Máy Master Sang Một Máy Ubuntu Thuần (Không Dùng Windows/WSL2)

*Ví dụ: Dùng máy Ubuntu thật (như `worker-huyen-master` `100.120.70.14` hoặc laptop cài Ubuntu thuần) làm Master.*

Trên máy Ubuntu thuần thì **còn đơn giản hơn nữa** vì không cần `wsl_tailscale_bridge.py` hay `socat`:

1. Đăng nhập Tailscale trên máy Ubuntu Master mới (`tailscale ip -4` $\rightarrow$ lấy IP `100.m.m.m`).
2. Tạo SSH key và copy sang 2 máy Worker:
   ```bash
   ssh-keygen -t ed25519 -N "" -f ~/.ssh/id_ed25519
   ssh-copy-id user@100.108.154.119
   ssh-copy-id nephis3@100.101.213.97
   ```
3. Copy `infra/ubuntu/cluster.env.example` $\rightarrow$ `infra/ubuntu/cluster.env`, sửa `MASTER_IP="100.m.m.m"`, `WORKER1_IP`, `WORKER2_IP`, `WORKER1_SSH_USER`, `WORKER2_SSH_USER`.
4. Chạy 3 lệnh duy nhất:
   ```bash
   ./infra/ubuntu/cluster_ctl.sh deploy
   ./infra/ubuntu/cluster_ctl.sh reset-hdfs
   ./infra/ubuntu/cluster_ctl.sh start
   ```

---

## Tình Huống 3: Bật Lại Cụm Sau Khi Tắt Máy / Khởi Động Lại Laptop Trước Giờ Thuyết Trình

Nếu không đổi máy nào mà chỉ vừa bật lại laptop Windows ở trên lớp:
1. Kiểm tra app **Tailscale** ở góc phải màn hình Windows đã báo `Connected` (và IP không đổi).
2. Mở **Windows PowerShell** tại thư mục `DS_Hadoop_Spark_TFIDF`, chạy đúng 1 lệnh:
   ```powershell
   .\infra\ubuntu\start_windows_master.ps1
   ```
3. Mở Web Search UI đọc từ HDFS:
   ```powershell
   wsl -d Ubuntu -- bash -lc "cd /opt/DS_Hadoop_Spark_TFIDF && python3 -m app.web_app --source hdfs://master-node:9000/output/merged_tfidf --port 8765"
   ```
