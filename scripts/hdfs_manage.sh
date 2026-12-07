#!/usr/bin/env bash
set -e

CMD="$1"
ARG1="$2"
ARG2="$3"

show_help() {
  echo "Usage: ./scripts/hdfs_manage.sh <command> [args]"
  echo ""
  echo "Commands:"
  echo "  init                 Create /data and /output directories on HDFS"
  echo "  ls [path]            List files in HDFS (default: /)"
  echo "  put <local> <hdfs>   Upload a local file/folder to HDFS"
  echo "  get <hdfs> <local>   Download a file/folder from HDFS to local"
  echo "  cat <hdfs_file>      Print content of a file on HDFS"
  echo "  clean [path]         Delete all contents inside /output (or specified path)"
  echo "  report               Show HDFS cluster status & DataNodes report"
}

case "$CMD" in
  init)
    docker exec namenode hdfs dfs -mkdir -p /data /output
    docker exec namenode hdfs dfs -ls /
    ;;
  ls)
    TARGET="${ARG1:-/}"
    docker exec namenode hdfs dfs -ls -h "$TARGET"
    ;;
  put)
    if [ -z "$ARG1" ] || [ -z "$ARG2" ]; then
      echo "Error: missing arguments. Usage: put <local_path> <hdfs_path>"
      exit 1
    fi
    BASENAME=$(basename "$ARG1")
    docker cp "$ARG1" "namenode:/tmp/$BASENAME"
    docker exec namenode hdfs dfs -put -f "/tmp/$BASENAME" "$ARG2"
    docker exec namenode rm -rf "/tmp/$BASENAME"
    echo "Uploaded $ARG1 -> hdfs://namenode:9000$ARG2"
    ;;
  get)
    if [ -z "$ARG1" ] || [ -z "$ARG2" ]; then
      echo "Error: missing arguments. Usage: get <hdfs_path> <local_path>"
      exit 1
    fi
    TMP_OUT="/tmp/hdfs_get_$$"
    docker exec namenode hdfs dfs -get "$ARG1" "$TMP_OUT"
    docker cp "namenode:$TMP_OUT" "$ARG2"
    docker exec namenode rm -rf "$TMP_OUT"
    echo "Downloaded hdfs://namenode:9000$ARG1 -> $ARG2"
    ;;
  cat)
    if [ -z "$ARG1" ]; then
      echo "Error: missing HDFS file path."
      exit 1
    fi
    docker exec namenode hdfs dfs -cat "$ARG1"
    ;;
  clean)
    TARGET="${ARG1:-/output/*}"
    docker exec namenode hdfs dfs -rm -r -f "$TARGET"
    echo "Cleaned HDFS path: $TARGET"
    ;;
  report)
    docker exec namenode hdfs dfsadmin -report
    ;;
  *)
    show_help
    ;;
esac