#!/usr/bin/env bash
# ==============================================================================
# Idempotent Ubuntu 22.04 / 24.04 Node Installer for Hadoop 3.3.6 + Spark 3.5.1
# Topology: 1 Master Node + 2 Ubuntu Worker Nodes
#
# Configures either:
#   --role master               (Master Node: HDFS NameNode + Spark Master/Driver)
#   --role worker --node-id 1|2 (Ubuntu Worker Node: HDFS DataNode + Spark Worker)
# ==============================================================================

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ENV_FILE="${SCRIPT_DIR}/cluster.env"
ROLE=""
NODE_ID="0"
CONFIGURE_UFW=0

while [[ $# -gt 0 ]]; do
  case "$1" in
    --role)
      ROLE="$2"
      shift 2
      ;;
    --node-id)
      NODE_ID="$2"
      shift 2
      ;;
    --env)
      ENV_FILE="$2"
      shift 2
      ;;
    --lock-ufw)
      CONFIGURE_UFW=1
      shift
      ;;
    *)
      echo "[ERROR] Unknown flag: $1" >&2
      exit 1
      ;;
  esac
done

if [[ "${ROLE}" != "master" && "${ROLE}" != "worker" ]]; then
  echo "[ERROR] --role must be 'master' or 'worker'" >&2
  exit 1
fi

if [[ ! -f "${ENV_FILE}" ]]; then
  echo "[ERROR] Cluster env file not found: ${ENV_FILE} (copy cluster.env.example -> cluster.env)" >&2
  exit 1
fi

# shellcheck disable=SC1090
source "${ENV_FILE}"

if [[ "${EUID}" -ne 0 ]]; then
  echo "[ERROR] Please run install_node.sh with sudo." >&2
  exit 1
fi

if [[ "${ROLE}" == "master" ]]; then
  THIS_IP="${MASTER_IP}"
  THIS_HOST="${MASTER_HOSTNAME}"
  CANDIDATE_USER="${MASTER_SSH_USER:-${SUDO_USER:-${CLUSTER_SSH_USER:-user}}}"
else
  case "${NODE_ID}" in
    1)
      THIS_IP="${WORKER1_IP}"
      THIS_HOST="${WORKER1_HOSTNAME}"
      CANDIDATE_USER="${WORKER1_SSH_USER:-${CLUSTER_SSH_USER:-${SUDO_USER:-user}}}"
      ;;
    2)
      THIS_IP="${WORKER2_IP}"
      THIS_HOST="${WORKER2_HOSTNAME}"
      CANDIDATE_USER="${WORKER2_SSH_USER:-${CLUSTER_SSH_USER:-${SUDO_USER:-user}}}"
      ;;
    *)
      echo "[ERROR] For --role worker in 2-worker topology, --node-id must be 1 or 2 (got '${NODE_ID}')" >&2
      exit 1
      ;;
  esac
fi

DN_PORT_OFFSET=0
if [[ "${ROLE}" == "worker" && "${NODE_ID}" -gt 1 ]]; then
  DN_PORT_OFFSET=$(( (NODE_ID - 1) * 10 ))
fi
DN_XFER_PORT=$((9866 + DN_PORT_OFFSET))
DN_HTTP_PORT=$((9864 + DN_PORT_OFFSET))
DN_IPC_PORT=$((9867 + DN_PORT_OFFSET))
RUN_USER="${CANDIDATE_USER}"
if ! id "${RUN_USER}" >/dev/null 2>&1; then
  RUN_USER="${SUDO_USER:-root}"
fi

echo "======================================================================"
echo " Provisioning Ubuntu Node: role=${ROLE} | host=${THIS_HOST} (${THIS_IP})"
echo " Service Owner User      : ${RUN_USER}"
echo "======================================================================"

# ------------------------------------------------------------------------------
# 1. OS Packages: OpenJDK 11 + Python 3 + NLP/Crawler Dependencies
# ------------------------------------------------------------------------------
export DEBIAN_FRONTEND=noninteractive
apt-get update -y
apt-get install -y \
  openjdk-11-jdk-headless \
  python3 \
  python3-pip \
  python3-bs4 \
  python3-cloudpickle \
  python3-lxml \
  python3-requests \
  curl \
  wget \
  rsync \
  tar \
  openssh-server \
  ca-certificates

JAVA_BIN="$(readlink -f "$(command -v java)")"
JAVA_HOME_DETECTED="$(dirname "$(dirname "${JAVA_BIN}")")"
echo "Detected JAVA_HOME=${JAVA_HOME_DETECTED}"

# ------------------------------------------------------------------------------
# 2. Deterministic /etc/hosts Mapping (Eliminates Ubuntu 127.0.1.1 & WSL2 Reset Trap)
# ------------------------------------------------------------------------------
if grep -qi microsoft /proc/version 2>/dev/null && ! grep -q 'generateHosts' /etc/wsl.conf 2>/dev/null; then
  printf '\n[network]\ngenerateHosts = false\n' >> /etc/wsl.conf
fi
sed -i '/# BEGIN TFIDF-CLUSTER-HOSTS/,/# END TFIDF-CLUSTER-HOSTS/d' /etc/hosts
sed -i -E "s/^(127\.0\.1\.1\s+.*(${MASTER_HOSTNAME}|${WORKER1_HOSTNAME}|${WORKER2_HOSTNAME}|spark-worker-1|spark-worker-2).*)$/# \1/" /etc/hosts

cat >> /etc/hosts <<EOF
# BEGIN TFIDF-CLUSTER-HOSTS
${MASTER_IP} ${MASTER_HOSTNAME} namenode spark-master
${WORKER1_IP} ${WORKER1_HOSTNAME} datanode1 spark-worker-1
${WORKER2_IP} ${WORKER2_HOSTNAME} datanode2 spark-worker-2
# END TFIDF-CLUSTER-HOSTS
EOF

# ------------------------------------------------------------------------------
# 3. Download & Extract Apache Hadoop 3.3.6 + Apache Spark 3.5.1
# ------------------------------------------------------------------------------
mkdir -p /opt /tmp/tfidf-downloads

if [[ ! -x "${HADOOP_HOME}/bin/hdfs" ]]; then
  HADOOP_TGZ="/tmp/tfidf-downloads/hadoop-${HADOOP_VERSION}.tar.gz"
  if [[ ! -f "${HADOOP_TGZ}" ]]; then
    echo "Downloading Apache Hadoop ${HADOOP_VERSION}..."
    curl -4 -fL --retry 3 \
      "https://dlcdn.apache.org/hadoop/common/hadoop-${HADOOP_VERSION}/hadoop-${HADOOP_VERSION}.tar.gz" \
      -o "${HADOOP_TGZ}" || \
    curl -4 -fL --retry 3 \
      "https://archive.apache.org/dist/hadoop/common/hadoop-${HADOOP_VERSION}/hadoop-${HADOOP_VERSION}.tar.gz" \
      -o "${HADOOP_TGZ}"
  fi
  rm -rf "${HADOOP_HOME}" "/opt/hadoop-${HADOOP_VERSION}"
  tar -xzf "${HADOOP_TGZ}" -C /opt
  ln -sfn "/opt/hadoop-${HADOOP_VERSION}" "${HADOOP_HOME}"
  rm -f "${HADOOP_TGZ}"
fi

if [[ ! -x "${SPARK_HOME}/bin/spark-submit" ]]; then
  SPARK_TGZ="/tmp/tfidf-downloads/spark-${SPARK_VERSION}-bin-hadoop3.tgz"
  if [[ ! -f "${SPARK_TGZ}" ]]; then
    echo "Downloading Apache Spark ${SPARK_VERSION}..."
    curl -4 -fL --retry 3 \
      "https://dlcdn.apache.org/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop3.tgz" \
      -o "${SPARK_TGZ}" || \
    curl -4 -fL --retry 3 \
      "https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop3.tgz" \
      -o "${SPARK_TGZ}"
  fi
  rm -rf "${SPARK_HOME}" "/opt/spark-${SPARK_VERSION}-bin-hadoop3"
  tar -xzf "${SPARK_TGZ}" -C /opt
  ln -sfn "/opt/spark-${SPARK_VERSION}-bin-hadoop3" "${SPARK_HOME}"
  rm -f "${SPARK_TGZ}"
fi
apt-get clean || true

# Patch Spark 3.5.1 bundled cloudpickle (2.2.1) to delegate to system cloudpickle (3.1+)
# so PySpark works natively on Ubuntu 24.04 / 26.04 (Python 3.12 - 3.14).
python3 - "${SPARK_HOME}" <<'PYEOF'
import pathlib, sys, zipfile
try:
    import cloudpickle as _cp
except ImportError:
    sys.exit(0)
if tuple(int(x) for x in _cp.__version__.split(".")[:2]) < (3, 0):
    sys.exit(0)

shim = (
    "import cloudpickle as _sys_cp\n"
    "from cloudpickle import *  # noqa\n"
    "CloudPickler = getattr(_sys_cp, 'CloudPickler', _sys_cp.Pickler)\n"
    "Pickler = CloudPickler\n"
    "__version__ = _sys_cp.__version__\n"
)
spark_home = pathlib.Path(sys.argv[1])
init_file = spark_home / "python" / "pyspark" / "cloudpickle" / "__init__.py"
if init_file.exists():
    init_file.write_text(shim, encoding="utf-8")

zpath = spark_home / "python" / "lib" / "pyspark.zip"
if zpath.exists():
    tmp_zip = zpath.with_suffix(".zip.tmp")
    with zipfile.ZipFile(zpath, "r") as zin, zipfile.ZipFile(tmp_zip, "w", zipfile.ZIP_DEFLATED) as zout:
        for item in zin.infolist():
            if item.filename == "pyspark/cloudpickle/__init__.py":
                zout.writestr(item, shim.encode("utf-8"))
            else:
                zout.writestr(item, zin.read(item.filename))
    tmp_zip.replace(zpath)
print(f"Patched PySpark cloudpickle -> system cloudpickle {_cp.__version__}")
PYEOF

# ------------------------------------------------------------------------------
# 4. Write Hadoop HDFS 2-Worker Configuration (Full Mirroring + Single-Survivor Write Safety)
# ------------------------------------------------------------------------------
mkdir -p "${HDFS_DATA_ROOT}/namenode" "${HDFS_DATA_ROOT}/datanode" "${HADOOP_HOME}/logs" "${SPARK_HOME}/logs"

cat > "${HADOOP_HOME}/etc/hadoop/core-site.xml" <<EOF
<configuration>
    <property>
        <name>fs.defaultFS</name>
        <value>hdfs://${MASTER_HOSTNAME}:9000</value>
    </property>
</configuration>
EOF

cat > "${HADOOP_HOME}/etc/hadoop/hdfs-site.xml" <<EOF
<configuration>
    <property>
        <name>dfs.replication</name>
        <value>${HDFS_REPLICATION}</value>
    </property>
    <property>
        <name>dfs.namenode.replication.min</name>
        <value>1</value>
    </property>
    <property>
        <name>dfs.client.block.write.replace-datanode-on-failure.enable</name>
        <value>true</value>
    </property>
    <property>
        <name>dfs.client.block.write.replace-datanode-on-failure.best-effort</name>
        <value>true</value>
    </property>
    <property>
        <name>dfs.namenode.name.dir</name>
        <value>file://${HDFS_DATA_ROOT}/namenode</value>
    </property>
    <property>
        <name>dfs.datanode.data.dir</name>
        <value>file://${HDFS_DATA_ROOT}/datanode</value>
    </property>
    <property>
        <name>dfs.namenode.rpc-bind-host</name>
        <value>0.0.0.0</value>
    </property>
    <property>
        <name>dfs.namenode.http-address</name>
        <value>0.0.0.0:9870</value>
    </property>
    <property>
        <name>dfs.datanode.address</name>
        <value>${THIS_IP}:${DN_XFER_PORT}</value>
    </property>
    <property>
        <name>dfs.datanode.http.address</name>
        <value>${THIS_IP}:${DN_HTTP_PORT}</value>
    </property>
    <property>
        <name>dfs.datanode.ipc.address</name>
        <value>${THIS_IP}:${DN_IPC_PORT}</value>
    </property>
    <property>
        <name>dfs.datanode.hostname</name>
        <value>${THIS_HOST}</value>
    </property>
    <property>
        <name>dfs.namenode.datanode.registration.ip-hostname-check</name>
        <value>false</value>
    </property>
    <property>
        <name>dfs.client.use.datanode.hostname</name>
        <value>true</value>
    </property>
    <property>
        <name>dfs.datanode.use.datanode.hostname</name>
        <value>true</value>
    </property>
    <property>
        <name>dfs.permissions.enabled</name>
        <value>false</value>
    </property>
</configuration>
EOF

cat > "${HADOOP_HOME}/etc/hadoop/workers" <<EOF
${WORKER1_HOSTNAME}
${WORKER2_HOSTNAME}
EOF

if ! grep -q "TFIDF_CLUSTER_ENV" "${HADOOP_HOME}/etc/hadoop/hadoop-env.sh"; then
  cat >> "${HADOOP_HOME}/etc/hadoop/hadoop-env.sh" <<EOF

# TFIDF_CLUSTER_ENV
export JAVA_HOME="${JAVA_HOME_DETECTED}"
export HDFS_NAMENODE_USER="${RUN_USER}"
export HDFS_DATANODE_USER="${RUN_USER}"
export HDFS_SECONDARYNAMENODE_USER="${RUN_USER}"
EOF
fi

# ------------------------------------------------------------------------------
# 5. Write Apache Spark 2-Worker Configuration (spark-env.sh, spark-defaults.conf, workers)
# ------------------------------------------------------------------------------
cat > "${SPARK_HOME}/conf/spark-env.sh" <<EOF
#!/usr/bin/env bash
export JAVA_HOME="${JAVA_HOME_DETECTED}"
export SPARK_MASTER_HOST="${MASTER_IP}"
export SPARK_MASTER_PORT="7077"
export SPARK_MASTER_WEBUI_PORT="8080"
export SPARK_LOCAL_IP="${THIS_IP}"
export SPARK_PUBLIC_DNS="${THIS_HOST}"
export SPARK_WORKER_CORES="${SPARK_WORKER_CORES}"
export SPARK_WORKER_MEMORY="${SPARK_WORKER_MEMORY}"
export PYSPARK_PYTHON="python3"
export PYSPARK_DRIVER_PYTHON="python3"
export PYTHONPATH="${PROJECT_DIR}"
export HADOOP_CONF_DIR="${HADOOP_HOME}/etc/hadoop"
EOF
chmod +x "${SPARK_HOME}/conf/spark-env.sh"

cat > "${SPARK_HOME}/conf/spark-defaults.conf" <<EOF
spark.master                     spark://${MASTER_HOSTNAME}:7077
spark.driver.host                ${MASTER_IP}
spark.driver.bindAddress         0.0.0.0
spark.driver.port                ${SPARK_DRIVER_PORT}
spark.blockManager.port          ${SPARK_BLOCKMGR_PORT}
spark.executorEnv.PYTHONPATH     ${PROJECT_DIR}
spark.hadoop.dfs.client.use.datanode.hostname true
spark.hadoop.dfs.client.block.write.replace-datanode-on-failure.best-effort true
EOF

cat > "${SPARK_HOME}/conf/workers" <<EOF
${WORKER1_HOSTNAME}
${WORKER2_HOSTNAME}
EOF

cat > /etc/profile.d/tfidf-cluster.sh <<EOF
export JAVA_HOME="${JAVA_HOME_DETECTED}"
export HADOOP_HOME="${HADOOP_HOME}"
export SPARK_HOME="${SPARK_HOME}"
export HADOOP_CONF_DIR="${HADOOP_HOME}/etc/hadoop"
export PYTHONPATH="${PROJECT_DIR}"
export PATH="\${HADOOP_HOME}/bin:\${HADOOP_HOME}/sbin:\${SPARK_HOME}/bin:\${SPARK_HOME}/sbin:\${PATH}"
EOF

chown -R "${RUN_USER}:${RUN_USER}" "${HDFS_DATA_ROOT}" "/opt/hadoop-${HADOOP_VERSION}" "/opt/spark-${SPARK_VERSION}-bin-hadoop3"
chown -h "${RUN_USER}:${RUN_USER}" "${HADOOP_HOME}" "${SPARK_HOME}"
if [[ -d "${PROJECT_DIR}" ]]; then
  chown -R "${RUN_USER}:${RUN_USER}" "${PROJECT_DIR}"
fi

# ------------------------------------------------------------------------------
# 6. Optional UFW Firewall Hardening (Restricts Cluster Ports to Tailscale/Cluster IPs)
# ------------------------------------------------------------------------------
if [[ "${CONFIGURE_UFW}" -eq 1 ]] && command -v ufw >/dev/null 2>&1; then
  ufw allow "${CLUSTER_SSH_PORT:-22}/tcp"
  if ip link show tailscale0 >/dev/null 2>&1; then
    ufw allow in on tailscale0
  fi
  for peer_ip in "${MASTER_IP}" "${WORKER1_IP}" "${WORKER2_IP}"; do
    ufw allow from "${peer_ip}"
  done
  echo "UFW rules updated to trust Tailscale & cluster peer IPs."
fi

# If running Master inside WSL2 where MASTER_IP lives on Windows Tailscale adapter,
# attach MASTER_IP/32 to loopback so Spark Master/Driver bind cleanly without BindException.
if [[ "${ROLE}" == "master" ]] && ! ip -4 addr show | grep -qF "${MASTER_IP}"; then
  ip addr add "${MASTER_IP}/32" dev lo 2>/dev/null || true
fi

echo "[OK] Node ${THIS_HOST} (${THIS_IP}) configured successfully as ${ROLE}!"
