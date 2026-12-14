# Infrastructure — Hadoop HDFS 3.3.6 & Apache Spark 3.5.1 (`1 Master + 2 Workers`)

Supports **two deployment topologies** with identical `1 Master + 2 Workers` (`dfs.replication = 2`) full-mirroring architecture:

1. **Primary Production Topology — Real Multi-Host Ubuntu Cluster (`infra/ubuntu/`)**:
   - **Master Node (`master-node` — `100.105.247.90`)**: Laptop running Windows + WSL2 Ubuntu (or native Ubuntu) — hosts `HDFS NameNode (:9870, :9000)`, `Spark Master & Driver (:8080, :7077, :7078, :4040)`, and `Web Search UI (:8765)`.
   - **Worker Node 1 (`worker-trang` — `100.108.154.119`)**: Ubuntu host running `HDFS DataNode 1 (:9866)` + `Spark Worker 1 (2 Cores, 1.5 GB RAM)`.
   - **Worker Node 2 (`worker-hai` — `100.101.213.97`)**: Ubuntu host running `HDFS DataNode 2 (:9876)` + `Spark Worker 2 (2 Cores, 1.5 GB RAM)`.
   - Full instructions: [`infra/ubuntu/README_UBUNTU_DEPLOY.md`](ubuntu/README_UBUNTU_DEPLOY.md) & node-replacement handbook: [`infra/ubuntu/HUONG_DAN_THAY_DOI_MASTER_WORKER.md`](ubuntu/HUONG_DAN_THAY_DOI_MASTER_WORKER.md).

2. **Single-Host Local Container Topology — Docker Compose (`infra/docker-compose.yml`)**:
   - **Hadoop HDFS 3.3.6:** `namenode` + `datanode1` + `datanode2` (`dfs.replication = 2`)
   - **Apache Spark 3.5.1:** `spark-master` + `spark-worker-1` + `spark-worker-2` (`6` containers total on `hadoop-spark-net`).

---

## Multi-Host Ubuntu Quick Commands

```powershell
# From Windows PowerShell on Master Laptop (starts Tailscale <-> WSL2 bridge + all 3 hosts):
.\infra\ubuntu\start_windows_master.ps1
```

```bash
# Inside Ubuntu / WSL2 on Master Node:
./infra/ubuntu/cluster_ctl.sh status        # Show JVM processes (jps) & HDFS report across all 3 hosts
./infra/ubuntu/cluster_ctl.sh kill-node2    # [DEMO] Kill Spark Worker 2 + DataNode 2 on worker-hai live
./infra/ubuntu/cluster_ctl.sh revive-node2  # [DEMO] Restore worker-hai back into the cluster
```

---

## Single-Host Docker Compose Quick Commands

```bash
# Build & start all 6 containers (NameNode + 2 DataNodes + Spark Master + 2 Spark Workers)
docker compose -f infra/docker-compose.yml up -d --build

# Or use the helper script (initializes /data/raw, /data/clean, /output on HDFS)
./scripts/cluster_up.sh

# Manage HDFS paths (auto-detects native Ubuntu HDFS or Docker NameNode)
./scripts/hdfs_manage.sh report
./scripts/hdfs_manage.sh ls /output/merged_tfidf
```
