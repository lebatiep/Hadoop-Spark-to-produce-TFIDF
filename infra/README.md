# Infrastructure - Hadoop HDFS & Apache Spark Cluster (Docker)

Docker setup for a distributed cluster consisting of:
- **Hadoop HDFS 3.3.6:** 1 NameNode + 2 DataNodes (`dfs.replication = 2`)
- **Apache Spark 3.5.1:** 1 Master + 3 Workers (1 Core, 1GB RAM per worker) running a custom Python 3 image (`tfidf-spark:3.5.1`) pre-installed with `beautifulsoup4`, `requests`, and `lxml`.

## 1. Prerequisites
- **Docker** and **Docker Compose (v2)** installed.

## 2. Build & Start the Cluster
First-time setup (or after modifying `infra/Dockerfile.spark`), build the custom Spark image and start all 7 containers:

```bash
docker compose -f infra/docker-compose.yml up -d --build
```

For subsequent runs, use the startup script from the project root directory (starts all 7 containers and initializes `/data` and `/output` on HDFS):

```bash
./scripts/cluster_up.sh
```

Verify that all 7 containers (`namenode`, `datanode1`, `datanode2`, `spark-master`, `spark-worker-1`, `spark-worker-2`, `spark-worker-3`) are running:

```bash
docker ps
```

## 3. Connection Info & Ports
- **HDFS NameNode UI:** `http://localhost:9870` (verify 2 Live Nodes under **Datanodes**)
- **HDFS RPC (for Spark/Python jobs):** `hdfs://namenode:9000`
- **Spark Master UI:** `http://localhost:8080` (verify 3 Alive Workers)
- **Spark Master RPC:** `spark://spark-master:7077`
- **Spark Job UI:** `http://localhost:4040` (active while a Spark job is running)
- **Internal Docker Network:** `hadoop-spark-net`

## 4. HDFS Data Management (`hdfs_manage.sh`)
Use the helper script to manage files on HDFS without typing long `docker exec` commands:

```bash
./scripts/hdfs_manage.sh init                    # Create /data and /output
./scripts/hdfs_manage.sh ls /data                # List files in HDFS
./scripts/hdfs_manage.sh put <local> <hdfs>      # Upload local file/folder to HDFS
./scripts/hdfs_manage.sh get <hdfs> <local>      # Download from HDFS to local
./scripts/hdfs_manage.sh cat <hdfs_file>         # View file content on HDFS
./scripts/hdfs_manage.sh clean /output/*         # Clean output directory
./scripts/hdfs_manage.sh report                  # Show HDFS cluster health report
```

## 5. Run a Spark Job (`spark-submit`)
The project root directory is mounted at `/workspace` inside all Spark containers. Submit a PySpark job using:

```bash
docker exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  /workspace/spark_jobs/tfidf_pipeline.py
```

## 6. Storage Fault-Tolerance Test (HDFS)
Run the automated storage crash test (stops `datanode2`, verifies read/write availability via replica on `datanode1`, and restores `datanode2`):

```bash
./benchmarks/fault_hdfs.sh
```

## 7. Stop the Cluster
- Stop containers while **keeping HDFS data**:
  ```bash
  docker compose -f infra/docker-compose.yml down
  ```
- Stop containers and **delete all HDFS data** (full reset):
  ```bash
  docker compose -f infra/docker-compose.yml down -v
  ```