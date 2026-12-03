# Infrastructure Layer (`feat/infra` — Thuong Hai)

Contains `docker-compose.yml`, `Dockerfile.spark`, and Hadoop/Spark cluster configurations:
- **HDFS NameNode**: `:9870` (Web UI), `:9000` (IPC)
- **HDFS DataNodes (x2+)**: `dfs.replication = 2`, co-located with Spark Workers for **Data Locality**
- **Spark Master**: `:8080` (Web UI), `:7077` (RPC)
- **Spark Workers (x3+)**: Python 3 + `requirements.txt` pre-installed
