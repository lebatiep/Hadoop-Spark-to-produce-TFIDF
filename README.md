# Hadoop HDFS & Apache Spark — Distributed Wikipedia Merged TF-IDF

> **Course:** Distributed Systems — ICT Department, USTH (Lecturer: Dr. Tran Giang Son)  
> **Topic 2:** Given a list of Wikipedia page URLs, crawl them and compute the merged TF-IDF of all pages using an advanced MapReduce framework (`Hadoop HDFS 3.3.6` + `Apache Spark 3.5.1`).  
> **Reference:** [deepakguptancsu/TFIDF-implementation-parallel-computing](https://github.com/deepakguptancsu/TFIDF-implementation-parallel-computing)

---

## 1. System Architecture & Multi-Host Deployment (`1 Master + 2 Ubuntu Workers`)

![Multi-Host Deployment Architecture](diagrams/project_visuals_ubuntu/01_ubuntu_vps_cluster_vi.png)

This project runs natively across **3 independent machines connected via Tailscale Mesh VPN** (with single-host Docker Compose and pure-Python fallback modes also supported):

| Role | Hostname | Tailscale IP | Active Daemons | Storage & Compute Role |
| :--- | :--- | :--- | :--- | :--- |
| **Master Node** | `master-node` *(Windows + WSL2 Ubuntu)* | `100.105.247.90` | `NameNode` (`:9870`, `:9000`), `Spark Master & Driver` (`:8080`, `:7077`, `:7078`, `:4040`), `Web UI` (`:8765`) | Control Plane, `sc.broadcast(N, L_total)`, Interactive Search UI |
| **Worker Node 1** | `worker-trang` *(Ubuntu Linux)* | `100.108.154.119` | `DataNode 1` (`:9866`), `Spark Worker 1` (`2 Cores, 1.5 GB RAM`) | Sharded Crawling, Node-Local HDFS Read/Write (`Rep=2` Full Mirror), RDD Partitions |
| **Worker Node 2** | `worker-hai` *(Ubuntu Linux)* | `100.101.213.97` | `DataNode 2` (`:9876`), `Spark Worker 2` (`2 Cores, 1.5 GB RAM`) | Sharded Crawling, Node-Local HDFS Read/Write (`Rep=2` Full Mirror), RDD Partitions |

### Core Distributed Systems Pillars
1. **Distributed Ingestion & Offline NLP (`crawler/`, `preprocessor/`, `pipeline/crawl_to_hdfs.py`)**: Two-stage URL canonicalization & post-redirect deduplication, polite parallel HTTPS fetching with exponential backoff, `#mw-content-text` boilerplate stripping (`-95.3%` size reduction), and stopword filtering.
2. **Full 2-Way Mirrored Storage (`Hadoop HDFS 3.3.6`)**: With `dfs.replication = 2` across **2 Worker DataNodes**, **100% of HDFS blocks are mirrored on BOTH Workers** (`Live_repl = 2`, `0` under-replicated blocks), achieving **100% Node-Local Data Locality** and surviving a complete single-host shutdown.
3. **In-Memory Pooled TF-IDF DAG (`Apache Spark 3.5.1`)**: Pools all $N$ cleaned articles into 1 virtual corpus of length $L_{\text{total}}$ to compute `Merged TF`, broadcasts `(N, L_total)` once per Worker, shuffles by `term` once to compute `DF(t)` and `IDF(t)`, and executes Zero-Reshuffle Co-Partitioned Joins in Executor RAM (`.cache()`) — eliminating the 6 disk I/O stages of traditional 3-job Hadoop MapReduce.
4. **Live Search UI & Fault-Tolerance (`app/`, `infra/ubuntu/cluster_ctl.sh`)**: Serves ranked `Merged TF-IDF` keywords and Top-10 contributing Wikipedia article links on `http://127.0.0.1:8765` (`< 1 ms` lookup) even when an entire Worker host is killed mid-execution (`cluster_ctl.sh kill-node2`).

---

## 2. Unified Mathematical Specification (Pooled / Merged-Document TF-IDF)

Following **Dr. Tran Giang Son's Pooled / Merged-Document TF specification** (full contract in [`docs/data_contract.md`](docs/data_contract.md)):

1. **Deduplicated Corpus ($N$) & Pooled Corpus Length ($L_{\text{total}}$)**:
   $$N = |D| \ge 1, \qquad L_{\text{total}} = \sum_{d \in D} \text{total\_terms}(d) \ge 1$$
2. **Pooled / Merged Term Frequency ($\text{TF}_{\text{merged}}$)** — concatenating all $N$ documents into 1 virtual super-document:
   $$\text{TF}_{\text{merged}}(t) = \frac{\sum_{d \in D} \text{count}(t, d)}{L_{\text{total}}}, \qquad \sum_{t \in V} \text{TF}_{\text{merged}}(t) = 1.0$$
3. **Document Frequency ($\text{DF}$) & Natural-Log Inverse Document Frequency ($\text{IDF}$)** across the $N$ distinct Wikipedia pages:
   $$\text{DF}(t) = \left|\{d \in D \mid \text{count}(t, d) \ge 1\}\right|, \qquad \text{IDF}(t) = \ln\!\left(\frac{N}{\text{DF}(t)}\right)$$
4. **Global Merged TF-IDF & Additive Per-Article Contribution**:
   $$\text{Merged\_TFIDF}(t) = \text{TF}_{\text{merged}}(t) \times \text{IDF}(t) = \sum_{d \in D} \underbrace{\left(\frac{\text{count}(t, d)}{L_{\text{total}}} \times \text{IDF}(t)\right)}_{\text{doc\_tfidf}(t, d)}$$

---

## 3. Quick Start

### A. Real Multi-Host Cluster (`1 Master Windows/WSL2 + 2 Ubuntu Workers`)
```powershell
# 1. Start Windows Tailscale <-> WSL2 bridge + NameNode + Spark Master + 2 Ubuntu Workers
.\infra\ubuntu\start_windows_master.ps1

# 2. Run full 200-page distributed Wikipedia crawl + Pooled TF-IDF + Global Merge
wsl -d Ubuntu -- bash -lc "cd /opt/DS_Hadoop_Spark_TFIDF && ./scripts/run_pipeline.sh --mode ubuntu --urls data/urls/urls_200.txt"

# 3. Launch Web Search UI reading directly from multi-host HDFS (:8765)
wsl -d Ubuntu -- bash -lc "cd /opt/DS_Hadoop_Spark_TFIDF && python3 -m app.web_app --source hdfs://master-node:9000/output/merged_tfidf --port 8765"
```
- Full multi-host deployment guide: [`infra/ubuntu/README_UBUNTU_DEPLOY.md`](infra/ubuntu/README_UBUNTU_DEPLOY.md)
- Guide for swapping Master or Worker nodes: [`infra/ubuntu/HUONG_DAN_THAY_DOI_MASTER_WORKER.md`](infra/ubuntu/HUONG_DAN_THAY_DOI_MASTER_WORKER.md)

### B. Single-Host Docker Cluster or Pure-Python Local Verification
```bash
# Run unit & oracle consistency test suite (< 1e-12 numerical precision)
python -m unittest discover -s tests -v

# Run local partitioned pipeline without JVM/Docker
./scripts/run_pipeline.sh --mode local --urls data/urls/urls_50.txt
```

---

## 4. Team Ownership ("Who Does What")

| Member | Role | Git Branch | Owned Modules |
| :--- | :--- | :--- | :--- |
| **Lê Bá Tiệp** *(Team Lead)* | Spark Core Pooled TF-IDF & Architecture Lead | `feat/spark` | `spark_jobs/tf_stage.py`, `spark_jobs/tfidf_pipeline.py`, `docs/` |
| **Trang** | Global Merged TF-IDF Aggregator | `feat/merge` | `spark_jobs/merge_tfidf.py`, `tests/test_merge_tfidf.py` |
| **Thượng Hải** | Multi-Host Ubuntu & HDFS Infrastructure Lead | `feat/infra` | `infra/ubuntu/`, `infra/`, `scripts/` |
| **Đoàn Việt** | Distributed Wikipedia Crawler Engineer | `feat/crawler` | `crawler/`, `pipeline/crawl_to_hdfs.py` |
| **Vũ Huyền** | HTML DOM Parser & Offline NLP Preprocessor | `feat/parser` | `preprocessor/`, `data/mock/`, `tests/test_preprocessor.py` |
| **Quang** | Web Search UI, CLI & Live Failover Verification | `feat/ui-fault` | `app/web_app.py`, `app/search_cli.py`, `tests/test_web_app.py` |
| **Nhật Nguyễn** | Dataset Curation, Visual Architecture & Slides | `docs/slides-diagrams` | `data/urls/`, `diagrams/`, `slides/` |
