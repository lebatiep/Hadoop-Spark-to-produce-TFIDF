#!/usr/bin/env bash
set -e

TEST_FILE="/data/fault_test.txt"
WRITE_TEST_FILE="/output/fault_write_test.txt"

echo "=== [1/6] Kiem tra trang thai cum HDFS ban dau (2 Live Nodes) ==="
docker exec namenode hdfs dfsadmin -report | grep -E "Live datanodes|Hostname"

echo ""
echo "=== [2/6] Day file du lieu mau len HDFS (replication = 2) ==="
docker exec namenode bash -c "echo 'HDFS Fault-Tolerance Test Data - USTH DS' | hdfs dfs -put -f - $TEST_FILE"
docker exec namenode hdfs fsck "$TEST_FILE" -files -blocks -locations | grep -E "Total blocks|DatanodeInfoWithStorage"

echo ""
echo "=== [3/6] GIA LAP SU CO: Tat container datanode2 ==="
docker stop datanode2
echo ">>> Dang doi 10 giay..."
sleep 10
echo ">>> Hay mo http://localhost:9870 -> tab Datanodes de chup anh (hien 1 Live Node)!"

echo ""
echo "=== [4/6] Kiem tra DOC du lieu tu Replica con lai (datanode1) ==="
docker exec namenode hdfs dfs -cat "$TEST_FILE"
echo ">>> DOC THANH CONG du datanode2 da sap!"

echo ""
echo "=== [5/6] Kiem tra GHI du lieu moi khi chi con 1 DataNode ==="
docker exec namenode bash -c "echo 'Write while datanode2 is down' | hdfs dfs -put -f - $WRITE_TEST_FILE"
docker exec namenode hdfs dfs -cat "$WRITE_TEST_FILE"
echo ">>> GHI THANH CONG!"

echo ""
echo "=== [6/6] Khoi phuc lai container datanode2 ==="
docker start datanode2
sleep 5
docker exec namenode hdfs dfsadmin -report | grep -E "Live datanodes|Hostname"
echo "=== HOAN TAT TEST FAULT-TOLERANCE HDFS ==="