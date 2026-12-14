#!/usr/bin/env bash
# ==============================================================================
# Multi-Host Ubuntu Cluster Controller (Run from Master Node)
# Controls 1 Master Node + 2 Ubuntu Worker Nodes over SSH.
#
# Commands:
#   ./infra/ubuntu/cluster_ctl.sh deploy          Sync repo + install Hadoop & Spark on all 3 hosts
#   ./infra/ubuntu/cluster_ctl.sh start           Format NameNode (if new) & start all daemons
#   ./infra/ubuntu/cluster_ctl.sh stop            Stop Spark & HDFS daemons across all 3 hosts
#   ./infra/ubuntu/cluster_ctl.sh status          Show JVM processes (jps) on all 3 hosts + HDFS report
#   ./infra/ubuntu/cluster_ctl.sh kill-worker2    [DEMO] Stop Spark Worker 2 live
#   ./infra/ubuntu/cluster_ctl.sh revive-worker2  [DEMO] Restart Spark Worker 2
#   ./infra/ubuntu/cluster_ctl.sh kill-datanode2  [DEMO] Stop HDFS DataNode 2 live
#   ./infra/ubuntu/cluster_ctl.sh revive-datanode2[DEMO] Restart HDFS DataNode 2
#   ./infra/ubuntu/cluster_ctl.sh kill-node2      [DEMO] Stop BOTH DataNode 2 & Spark Worker 2
#   ./infra/ubuntu/cluster_ctl.sh revive-node2    [DEMO] Restart BOTH DataNode 2 & Spark Worker 2
# ==============================================================================

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
ENV_FILE="${SCRIPT_DIR}/cluster.env"

if [[ ! -f "${ENV_FILE}" ]]; then
  echo "[ERROR] Missing ${ENV_FILE}." >&2
  echo "        Run: cp infra/ubuntu/cluster.env.example infra/ubuntu/cluster.env && nano infra/ubuntu/cluster.env" >&2
  exit 1
fi

# shellcheck disable=SC1090
source "${ENV_FILE}"

ACTION="${1:-status}"

SSH_OPTS=(-p "${CLUSTER_SSH_PORT:-22}" -o StrictHostKeyChecking=accept-new -o ConnectTimeout=8 -o ServerAliveInterval=30)
if [[ -n "${CLUSTER_SSH_KEY:-}" ]]; then
  SSH_OPTS+=(-i "${CLUSTER_SSH_KEY}")
fi

RSYNC_RSH="ssh -p ${CLUSTER_SSH_PORT:-22} -o StrictHostKeyChecking=accept-new -o ServerAliveInterval=30"
if [[ -n "${CLUSTER_SSH_KEY:-}" ]]; then
  RSYNC_RSH="${RSYNC_RSH} -i ${CLUSTER_SSH_KEY}"
fi

WORKER_IPS=("${WORKER1_IP}" "${WORKER2_IP}")
WORKER_NAMES=("${WORKER1_HOSTNAME}" "${WORKER2_HOSTNAME}")
WORKER_USERS=("${WORKER1_SSH_USER:-${CLUSTER_SSH_USER}}" "${WORKER2_SSH_USER:-${CLUSTER_SSH_USER}}")

ssh_user_for_host() {
  local host_ip="$1"
  if [[ "${host_ip}" == "${WORKER1_IP}" ]]; then
    echo "${WORKER1_SSH_USER:-${CLUSTER_SSH_USER}}"
  elif [[ "${host_ip}" == "${WORKER2_IP}" ]]; then
    echo "${WORKER2_SSH_USER:-${CLUSTER_SSH_USER}}"
  else
    echo "${CLUSTER_SSH_USER}"
  fi
}

remote_exec() {
  local host_ip="$1"
  shift
  local ssh_user
  ssh_user="$(ssh_user_for_host "${host_ip}")"
  ssh "${SSH_OPTS[@]}" "${ssh_user}@${host_ip}" "$@"
}

sync_repo_to_host() {
  local host_ip="$1"
  local ssh_user
  ssh_user="$(ssh_user_for_host "${host_ip}")"
  remote_exec "${host_ip}" "if [[ ! -d '${PROJECT_DIR}' || ! -w '${PROJECT_DIR}' ]]; then sudo mkdir -p '${PROJECT_DIR}' && sudo chown -R '${ssh_user}:${ssh_user}' '${PROJECT_DIR}'; fi"
  rsync -az --delete \
    --exclude '.git/' \
    --exclude '__pycache__/' \
    --exclude '*.pyc' \
    --exclude 'data/raw/*' \
    --exclude 'output/*' \
    -e "${RSYNC_RSH}" \
    "${REPO_ROOT}/" "${ssh_user}@${host_ip}:${PROJECT_DIR}/"
}

case "${ACTION}" in
  deploy)
    echo ">>> [1/2] Provisioning Master Node (${MASTER_HOSTNAME} - ${MASTER_IP})..."
    if [[ "${REPO_ROOT}" != "${PROJECT_DIR}" ]]; then
      sudo mkdir -p "${PROJECT_DIR}"
      sudo chown -R "$(whoami):$(whoami)" "${PROJECT_DIR}"
      rsync -a --delete --exclude '.git/' --exclude '__pycache__/' "${REPO_ROOT}/" "${PROJECT_DIR}/"
    fi
    sudo bash "${SCRIPT_DIR}/install_node.sh" --role master --env "${ENV_FILE}"

    echo ""
    echo ">>> [2/2] Syncing codebase & installing Hadoop/Spark across 2 Ubuntu Worker Nodes..."
    for idx in 0 1; do
      node_num=$((idx + 1))
      w_ip="${WORKER_IPS[$idx]}"
      w_name="${WORKER_NAMES[$idx]}"
      w_user="$(ssh_user_for_host "${w_ip}")"
      echo "--- Deploying to Worker ${node_num}: ${w_name} (${w_user}@${w_ip}) ---"
      sync_repo_to_host "${w_ip}"
      if [[ -d "/opt/spark-${SPARK_VERSION}-bin-hadoop3" ]]; then
        remote_exec "${w_ip}" "sudo mkdir -p '/opt/spark-${SPARK_VERSION}-bin-hadoop3' && sudo chown -R '${w_user}:${w_user}' '/opt/spark-${SPARK_VERSION}-bin-hadoop3'"
        rsync -az --delete --exclude 'logs/*' -e "${RSYNC_RSH}" "/opt/spark-${SPARK_VERSION}-bin-hadoop3/" "${w_user}@${w_ip}:/opt/spark-${SPARK_VERSION}-bin-hadoop3/"
        remote_exec "${w_ip}" "sudo ln -sfn '/opt/spark-${SPARK_VERSION}-bin-hadoop3' '${SPARK_HOME}'"
      fi
      remote_exec "${w_ip}" "sudo bash '${PROJECT_DIR}/infra/ubuntu/install_node.sh' --role worker --node-id '${node_num}' --env '${PROJECT_DIR}/infra/ubuntu/cluster.env'"
    done
    echo ""
    echo "[OK] All 3 machines (1 Master + 2 Ubuntu Workers) provisioned! Next run: ./infra/ubuntu/cluster_ctl.sh start"
    ;;

  sync)
    echo ">>> Syncing latest project code & cluster.env to both Ubuntu Worker Nodes..."
    if [[ "${REPO_ROOT}" != "${PROJECT_DIR}" && -d "${PROJECT_DIR}" ]]; then
      rsync -a --delete --exclude '.git/' --exclude '__pycache__/' "${REPO_ROOT}/" "${PROJECT_DIR}/"
    fi
    for idx in 0 1; do
      w_ip="${WORKER_IPS[$idx]}"
      w_name="${WORKER_NAMES[$idx]}"
      echo "  -> ${w_name} (${w_ip})"
      sync_repo_to_host "${w_ip}"
    done
    echo "[OK] Code synced across all Ubuntu nodes."
    ;;

  start)
    if [[ ! -d "${HDFS_DATA_ROOT}/namenode/current" ]]; then
      echo ">>> First boot detected: formatting HDFS NameNode on Master Node..."
      "${HADOOP_HOME}/bin/hdfs" namenode -format -force -nonInteractive
    fi

    echo ">>> Starting HDFS NameNode on Master Node (${MASTER_HOSTNAME})..."
    "${HADOOP_HOME}/bin/hdfs" --daemon start namenode

    echo ">>> Starting HDFS DataNodes on both Ubuntu Worker Nodes..."
    for idx in 0 1; do
      w_ip="${WORKER_IPS[$idx]}"
      w_name="${WORKER_NAMES[$idx]}"
      echo "  -> DataNode on ${w_name} (${w_ip})"
      remote_exec "${w_ip}" "${HADOOP_HOME}/bin/hdfs --daemon start datanode"
    done

    echo ">>> Starting Spark Master on Master Node (${MASTER_HOSTNAME})..."
    "${SPARK_HOME}/sbin/start-master.sh"

    echo ">>> Starting Spark Workers on both Ubuntu Worker Nodes..."
    for idx in 0 1; do
      w_ip="${WORKER_IPS[$idx]}"
      w_name="${WORKER_NAMES[$idx]}"
      echo "  -> Spark Worker on ${w_name} (${w_ip}) -> ${SPARK_MASTER_URI}"
      remote_exec "${w_ip}" "${SPARK_HOME}/sbin/start-worker.sh '${SPARK_MASTER_URI}'"
    done

    sleep 4
    echo ">>> Initializing HDFS directories (/data/raw, /data/clean, /output)..."
    "${HADOOP_HOME}/bin/hdfs" dfs -mkdir -p /data/raw /data/clean /output

    echo ""
    echo "======================================================================"
    echo " 3-Host Ubuntu Cluster (1 Master + 2 Workers) is LIVE!"
    echo " - HDFS NameNode Web UI : http://${MASTER_IP}:9870  (or http://localhost:9870)"
    echo " - Spark Master Web UI  : http://${MASTER_IP}:8080  (or http://localhost:8080)"
    echo " - Live Spark DAG UI    : http://localhost:4040     (during spark-submit)"
    echo "======================================================================"
    ;;

  stop)
    echo ">>> Stopping Spark Workers & HDFS DataNodes on both Ubuntu Worker Nodes..."
    for idx in 0 1; do
      w_ip="${WORKER_IPS[$idx]}"
      remote_exec "${w_ip}" "${SPARK_HOME}/sbin/stop-worker.sh || true; ${HADOOP_HOME}/bin/hdfs --daemon stop datanode || true" || true
    done
    echo ">>> Stopping Spark Master & HDFS NameNode on Master Node..."
    "${SPARK_HOME}/sbin/stop-master.sh" || true
    "${HADOOP_HOME}/bin/hdfs" --daemon stop namenode || true
    echo "[OK] Cluster stopped."
    ;;

  status)
    echo "=== [Master Node: ${MASTER_HOSTNAME} (${MASTER_IP})] JVM Processes ==="
    jps
    for idx in 0 1; do
      w_ip="${WORKER_IPS[$idx]}"
      w_name="${WORKER_NAMES[$idx]}"
      echo ""
      echo "=== [Ubuntu Worker $((idx + 1)): ${w_name} (${w_ip})] JVM Processes ==="
      remote_exec "${w_ip}" "jps" || echo "  [OFFLINE / UNREACHABLE]"
    done
    echo ""
    echo "=== HDFS Cluster Replication & DataNodes Report ==="
    "${HADOOP_HOME}/bin/hdfs" dfsadmin -report | head -n 35 || true
    ;;

  reset-hdfs)
    echo ">>> Resetting HDFS storage directories across Master & 2 Workers (fixes clusterID mismatch after Master swap)..."
    "$0" stop || true
    rm -rf "${HDFS_DATA_ROOT}/namenode/"*
    for idx in 0 1; do
      w_ip="${WORKER_IPS[$idx]}"
      w_name="${WORKER_NAMES[$idx]}"
      echo "  -> Clearing old DataNode metadata on ${w_name} (${w_ip})"
      remote_exec "${w_ip}" "rm -rf '${HDFS_DATA_ROOT}/datanode/'*"
    done
    "${HADOOP_HOME}/bin/hdfs" namenode -format -force -nonInteractive
    echo "[OK] HDFS formatted cleanly across all 3 hosts with unified clusterID! Next run: ./infra/ubuntu/cluster_ctl.sh start"
    ;;

  kill-worker2)
    echo ">>> [FAULT INJECTION] Killing Spark Worker 2 on ${WORKER2_HOSTNAME} (${WORKER2_IP})..."
    remote_exec "${WORKER2_IP}" "${SPARK_HOME}/sbin/stop-worker.sh"
    echo "[OK] Spark Worker 2 stopped! Watch Spark Master (:8080) & DAG UI (:4040) replay lost partitions onto Worker 1."
    ;;

  revive-worker2)
    echo ">>> [RECOVERY] Restarting Spark Worker 2 on ${WORKER2_HOSTNAME} (${WORKER2_IP})..."
    remote_exec "${WORKER2_IP}" "${SPARK_HOME}/sbin/start-worker.sh '${SPARK_MASTER_URI}'"
    echo "[OK] Spark Worker 2 rejoined ${SPARK_MASTER_URI}!"
    ;;

  kill-datanode2)
    echo ">>> [FAULT INJECTION] Stopping HDFS DataNode 2 on ${WORKER2_HOSTNAME} (${WORKER2_IP})..."
    remote_exec "${WORKER2_IP}" "${HADOOP_HOME}/bin/hdfs --daemon stop datanode"
    echo "[OK] DataNode 2 is OFFLINE! 100% of HDFS blocks remain readable/writable on mirrored DataNode 1."
    ;;

  revive-datanode2)
    echo ">>> [RECOVERY] Restarting HDFS DataNode 2 on ${WORKER2_HOSTNAME} (${WORKER2_IP})..."
    remote_exec "${WORKER2_IP}" "${HADOOP_HOME}/bin/hdfs --daemon start datanode"
    echo "[OK] DataNode 2 is back online!"
    ;;

  kill-node2|kill-vps2)
    echo ">>> [FULL HOST FAULT INJECTION] Taking down BOTH Spark Worker 2 & HDFS DataNode 2 on ${WORKER2_HOSTNAME} (${WORKER2_IP})..."
    remote_exec "${WORKER2_IP}" "${SPARK_HOME}/sbin/stop-worker.sh || true; ${HADOOP_HOME}/bin/hdfs --daemon stop datanode || true"
    echo "[OK] Entire Worker Node 2 compute + storage offline! Cluster continues uninterrupted on surviving Worker Node 1."
    ;;

  revive-node2|revive-vps2)
    echo ">>> [FULL HOST RECOVERY] Bringing back HDFS DataNode 2 & Spark Worker 2 on ${WORKER2_HOSTNAME} (${WORKER2_IP})..."
    remote_exec "${WORKER2_IP}" "${HADOOP_HOME}/bin/hdfs --daemon start datanode && ${SPARK_HOME}/sbin/start-worker.sh '${SPARK_MASTER_URI}'"
    echo "[OK] Worker Node 2 compute + storage restored!"
    ;;

  *)
    echo "Usage: $0 {deploy|sync|start|stop|status|reset-hdfs|kill-worker2|revive-worker2|kill-datanode2|revive-datanode2|kill-node2|revive-node2}"
    exit 1
    ;;
esac
