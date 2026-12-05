#!/usr/bin/env bash
set -e

echo "=== Starting Hadoop HDFS + Apache Spark Cluster ==="
docker compose -f infra/docker-compose.yml up -d

echo "=== Waiting for HDFS NameNode to be ready ==="
sleep 10

echo "=== Initializing /data and /output directories on HDFS ==="
docker exec namenode hdfs dfs -mkdir -p /data /output
docker exec namenode hdfs dfs -ls /

echo ""
echo "Cluster is UP!"
echo "- HDFS NameNode UI : http://localhost:9870"
echo "- Spark Master UI  : http://localhost:8080"
echo "- Spark Job UI     : http://localhost:4040 (active while a job is running)"