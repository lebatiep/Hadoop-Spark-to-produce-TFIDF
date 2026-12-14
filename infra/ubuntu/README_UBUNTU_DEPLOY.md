# Hướng Dẫn Triển Khai Thật: 1 Máy Master (Windows/WSL2 hoặc Ubuntu) + 2 Máy Worker Ubuntu

Tài liệu này hướng dẫn triển khai hệ thống **Hadoop HDFS 3.3.6 + Apache Spark 3.5.1** chạy thật (Native JVM Daemons) trên **3 máy độc lập qua mạng Tailscale Mesh VPN**:
- **Máy Master (`master-node` — `100.105.247.90`)**: Laptop Windows chạy **WSL2 Ubuntu** (hoặc máy Ubuntu thuần) — chạy `HDFS NameNode (:9870, :9000)`, `Spark Master & Driver (:8080, :7077, :7078, :4040)` và `Web Search UI (:8765)`.
- **Worker 1 (`worker-trang` — `100.108.154.119`, user `user`)**: Máy Ubuntu chạy **`HDFS DataNode 1 (:9866)` + `Spark Worker 1`**.
- **Worker 2 (`worker-hai` — `100.101.213.97`, user `nephis3`)**: Máy Ubuntu chạy **`HDFS DataNode 2 (:9876)` + `Spark Worker 2`**.

Với **`dfs.replication = 2`** trên đúng **2 máy Worker**, **100% các block dữ liệu được nhân bản gương (`Live_repl = 2`) trên cả 2 máy**, đạt **100% Data Locality tuyệt đối** và chịu lỗi sập toàn bộ 1 máy Worker không mất dữ liệu!

> Nếu bạn cần **đổi sang laptop Master khác** hoặc **thay máy Worker khác**, xem ngay sổ tay: [`HUONG_DAN_THAY_DOI_MASTER_WORKER.md`](HUONG_DAN_THAY_DOI_MASTER_WORKER.md).

---

## Bước 1: Đưa Cả 3 Máy Vào Chung Mạng `Tailscale`

Đảm bảo cả 3 máy đều kết nối Tailscale và báo đèn xanh `Connected`:
```bash
curl -fsSL https://tailscale.com/install.sh | sh
sudo tailscale up
tailscale ip -4
```

---

## Bước 2: Cấp SSH Key Từ Máy Master Sang 2 Máy Worker

Trên terminal Ubuntu / WSL2 (`wsl -d Ubuntu`) của **Máy Master**:
```bash
ssh-keygen -t ed25519 -N "" -f ~/.ssh/id_ed25519
ssh-copy-id user@100.108.154.119
ssh-copy-id nephis3@100.101.213.97
```

---

## Bước 3: Cấu Hình `cluster.env`, Cài Đặt & Bật Toàn Cụm

1. Copy `infra/ubuntu/cluster.env.example` thành `infra/ubuntu/cluster.env` và kiểm tra IP / User SSH của 3 máy:
   - `MASTER_IP="100.105.247.90"`
   - `WORKER1_IP="100.108.154.119"`, `WORKER1_HOSTNAME="worker-trang"`, `WORKER1_SSH_USER="user"`
   - `WORKER2_IP="100.101.213.97"`, `WORKER2_HOSTNAME="worker-hai"`, `WORKER2_SSH_USER="nephis3"`
2. Chạy cài đặt tự động (Java 11, Hadoop 3.3.6, Spark 3.5.1, bản vá `cloudpickle 3.1+` cho Python 3.12–3.14):
   ```bash
   chmod +x infra/ubuntu/*.sh scripts/*.sh
   ./infra/ubuntu/cluster_ctl.sh deploy
   ```
3. **Bật cụm:**
   - **Nếu Máy Master là Windows + WSL2:** Mở Windows PowerShell chạy 1 lệnh:
     ```powershell
     .\infra\ubuntu\start_windows_master.ps1
     ```
   - **Nếu Máy Master là Ubuntu thuần:**
     ```bash
     ./infra/ubuntu/cluster_ctl.sh start
     ```
4. Kiểm tra trạng thái trên trình duyệt:
   - **HDFS NameNode UI (`Live Nodes: 2`):** http://localhost:9870
   - **Spark Master UI (`Workers: 2 ALIVE`):** http://localhost:8080

---

## Bước 4: Chạy Pipeline Crawl 200 Bài Wikipedia + Spark Merged TF-IDF

```bash
# Trong Ubuntu / WSL2 trên Máy Master:
cd /opt/DS_Hadoop_Spark_TFIDF
./scripts/run_pipeline.sh --mode ubuntu --urls data/urls/urls_200.txt --top 20

# Bật giao diện Web Search UI đọc trực tiếp từ HDFS đa máy (:8765):
python3 -m app.web_app --source hdfs://master-node:9000/output/merged_tfidf --port 8765
```

---

## Bước 5: Kịch Bản Demo Đánh Sập Nóng `worker-hai` Trước Mặt Giảng Viên (`Fault-Tolerance`)

1. Mở Terminal 1 chạy tính toán TF-IDF (giữ `:4040` sống 120s để chiếu Spark DAG):
   ```bash
   ./scripts/run_pipeline.sh --mode ubuntu --skip-crawl --keep-ui-sec 120
   ```
2. Ngay khi Terminal 1 đang tính toán, sang Terminal 2 đánh sập toàn bộ `worker-hai` (cả `Spark Worker 2` lẫn `HDFS DataNode 2`):
   ```bash
   ./infra/ubuntu/cluster_ctl.sh kill-node2
   ```
3. Chiếu `http://localhost:8080`, `http://localhost:4040` và `http://127.0.0.1:8765`: `worker-hai` chuyển sang `DEAD`, còn `worker-trang` tự động tính bù các phân vùng bị mất qua **RDD Lineage** và phục vụ 100% dữ liệu HDFS không gián đoạn!
4. Hồi phục lại `worker-hai` sau khi demo:
   ```bash
   ./infra/ubuntu/cluster_ctl.sh revive-node2
   ```
