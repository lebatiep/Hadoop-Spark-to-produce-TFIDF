#!/usr/bin/env bash
set -e

CMD="${1:-}"
ARG1="${2:-}"
ARG2="${3:-}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
if [[ -f "${REPO_ROOT}/infra/ubuntu/cluster.env" ]]; then
  # shellcheck disable=SC1091
  source "${REPO_ROOT}/infra/ubuntu/cluster.env"
fi

NAMENODE_URI="${HDFS_NAMENODE_URI:-hdfs://namenode:9000}"

resolve_native_hdfs() {
  if command -v hdfs >/dev/null 2>&1; then
    command -v hdfs
  elif [[ -x "${HADOOP_HOME:-/opt/hadoop}/bin/hdfs" ]]; then
    echo "${HADOOP_HOME:-/opt/hadoop}/bin/hdfs"
  else
    echo ""
  fi
}

NATIVE_HDFS="$(resolve_native_hdfs)"

show_help() {
  echo "Usage: ./scripts/hdfs_manage.sh <command> [args]"
  echo ""
  echo "Automatically uses native Ubuntu Hadoop CLI (\${HADOOP_HOME}/bin/hdfs) when"
  echo "deployed on real Ubuntu hosts, or falls back to Docker container 'namenode'."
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

run_hdfs_dfs() {
  if [[ -n "${NATIVE_HDFS}" ]]; then
    "${NATIVE_HDFS}" dfs "$@"
  else
    docker exec namenode hdfs dfs "$@"
  fi
}

case "$CMD" in
  init)
    run_hdfs_dfs -mkdir -p /data/raw /data/clean /output
    run_hdfs_dfs -ls /
    ;;
  ls)
    TARGET="${ARG1:-/}"
    run_hdfs_dfs -ls -h "$TARGET"
    ;;
  put)
    if [ -z "$ARG1" ] || [ -z "$ARG2" ]; then
      echo "Error: missing arguments. Usage: put <local_path> <hdfs_path>"
      exit 1
    fi
    if [[ -n "${NATIVE_HDFS}" ]]; then
      "${NATIVE_HDFS}" dfs -put -f "$ARG1" "$ARG2"
    else
      BASENAME=$(basename "$ARG1")
      docker cp "$ARG1" "namenode:/tmp/$BASENAME"
      docker exec namenode hdfs dfs -put -f "/tmp/$BASENAME" "$ARG2"
      docker exec namenode rm -rf "/tmp/$BASENAME"
    fi
    echo "Uploaded $ARG1 -> ${NAMENODE_URI}$ARG2"
    ;;
  get)
    if [ -z "$ARG1" ] || [ -z "$ARG2" ]; then
      echo "Error: missing arguments. Usage: get <hdfs_path> <local_path>"
      exit 1
    fi
    if [[ -n "${NATIVE_HDFS}" ]]; then
      "${NATIVE_HDFS}" dfs -get "$ARG1" "$ARG2"
    else
      TMP_OUT="/tmp/hdfs_get_$$"
      docker exec namenode hdfs dfs -get "$ARG1" "$TMP_OUT"
      docker cp "namenode:$TMP_OUT" "$ARG2"
      docker exec namenode rm -rf "$TMP_OUT"
    fi
    echo "Downloaded ${NAMENODE_URI}$ARG1 -> $ARG2"
    ;;
  cat)
    if [ -z "$ARG1" ]; then
      echo "Error: missing HDFS file path."
      exit 1
    fi
    run_hdfs_dfs -cat "$ARG1"
    ;;
  clean)
    TARGET="${ARG1:-/output/*}"
    run_hdfs_dfs -rm -r -f "$TARGET"
    echo "Cleaned HDFS path: $TARGET"
    ;;
  report)
    if [[ -n "${NATIVE_HDFS}" ]]; then
      "${NATIVE_HDFS}" dfsadmin -report
    else
      docker exec namenode hdfs dfsadmin -report
    fi
    ;;
  *)
    show_help
    ;;
esac
