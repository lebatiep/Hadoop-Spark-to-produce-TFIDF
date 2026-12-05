# Infrastructure Layer (`feat/infra` — Thuong Hai)

Contains `docker-compose.yml`, `Dockerfile.spark`, and Hadoop/Spark cluster configurations:
- **HDFS NameNode**: `:9870` (Web UI), `:9000` (IPC)
- **HDFS DataNodes (x2+)**: `dfs.replication = 2`, co-located with Spark Workers for **Data Locality**
- **Spark Master**: `:8080` (Web UI), `:7077` (RPC)
- **Spark Workers (x3+)**: Python 3 + `requirements.txt` pre-installed
# Infrastructure - Hadoop HDFS Cluster (Docker)

# Infrastructure - Hadoop HDFS & Apache Spark Cluster (Docker)

Docker setup for a distributed cluster consisting of:
- **Hadoop HDFS 3.3.6:** 1 NameNode + 2 DataNodes (`dfs.replication = 2`)
- **Apache Spark 3.5.1:** 1 Master + 3 Workers (1 Core, 1GB RAM per worker)

## 1. Prerequisites
- **Docker** and **Docker Compose (v2)** installed.

## 2. Start the Cluster
Run the startup script from the project root directory (starts all 7 containers and initializes `/data` and `/output` on HDFS):

```bash
./scripts/cluster_up.sh
```

Or start manually with Docker Compose:

```bash
docker compose -f infra/docker-compose.yml up -d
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

## 4. Run a Spark Job (`spark-submit`)
The project root directory is mounted at `/workspace` inside all Spark containers. Submit a PySpark job using:

```bash
docker exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  /workspace/spark_jobs/tfidf_pipeline.py
```

## 5. Stop the Cluster
- Stop containers while **keeping HDFS data**:
  ```bash
  docker compose -f infra/docker-compose.yml down
  ```
- Stop containers and **delete all HDFS data** (full reset):
  ```bash
  docker compose -f infra/docker-compose.yml down -v
  ```