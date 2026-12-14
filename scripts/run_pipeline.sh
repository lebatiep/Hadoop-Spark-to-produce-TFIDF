#!/usr/bin/env bash
# ==============================================================================
# Task T21: End-to-End Distributed Wikipedia Merged TF-IDF Pipeline
# Flow: urls_200.txt -> Crawl & Clean -> HDFS (/data/clean) -> Spark Stage 3A
#       (TF-IDF DAG) -> Spark Stage 3B (Global Merged TF-IDF)
#
# Supports 3 execution backends:
#   --mode ubuntu  : Real Multi-Host Ubuntu Cluster (1 Master Node + 2 Ubuntu Worker Nodes)
#   --mode cluster : Single-host Docker Compose cluster (NameNode + DataNodes + Spark)
#   --mode local   : Pure-Python partitioned DAG fallback when neither Ubuntu cluster nor Docker is up
#   --mode auto    : Prefers native Ubuntu Hadoop/Spark if installed, else Docker cluster, else local
# ==============================================================================

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
cd "${REPO_ROOT}"

if [[ -f "${REPO_ROOT}/infra/ubuntu/cluster.env" ]]; then
  # shellcheck disable=SC1091
  source "${REPO_ROOT}/infra/ubuntu/cluster.env"
fi

URLS_FILE="data/urls/urls_200.txt"
MODE="auto"
PARTITIONS=""
CRAWL_WORKERS=8
TOP_K=15
KEEP_UI_SEC=0
SKIP_CRAWL=0

show_help() {
  cat <<'EOF'
Usage: ./scripts/run_pipeline.sh [options]

Options:
  --urls <path>           Input Wikipedia URL list (default: data/urls/urls_200.txt)
  --mode <auto|ubuntu|cluster|local>
                          Execution backend (default: auto)
  --partitions <int>      RDD hash partitions (default: auto 2x Spark Worker cores)
  --crawl-workers <int>   Parallel HTTP fetcher shards for Stage 1 (default: 8)
  --top <int>             Number of top TF-IDF entries to log (default: 15)
  --keep-ui-sec <int>     Keep Spark DAG Web UI (:4040) alive after Stage 3A (default: 0)
  --skip-crawl            Reuse existing cleaned JSONL / HDFS /data/clean dataset
  -h, --help              Show this help message
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --urls)
      URLS_FILE="$2"
      shift 2
      ;;
    --mode)
      MODE="$2"
      shift 2
      ;;
    --partitions)
      PARTITIONS="$2"
      shift 2
      ;;
    --crawl-workers)
      CRAWL_WORKERS="$2"
      shift 2
      ;;
    --top)
      TOP_K="$2"
      shift 2
      ;;
    --keep-ui-sec)
      KEEP_UI_SEC="$2"
      shift 2
      ;;
    --skip-crawl)
      SKIP_CRAWL=1
      shift
      ;;
    -h|--help)
      show_help
      exit 0
      ;;
    *)
      echo "[ERROR] Unknown argument: $1" >&2
      show_help
      exit 1
      ;;
  esac
done

detect_host_python() {
  if command -v python3 >/dev/null 2>&1 && python3 -c "import sys" >/dev/null 2>&1; then
    echo "python3"
  elif command -v python >/dev/null 2>&1 && python -c "import sys" >/dev/null 2>&1; then
    echo "python"
  else
    echo ""
  fi
}

ubuntu_native_available() {
  local s_home="${SPARK_HOME:-/opt/spark}"
  local h_home="${HADOOP_HOME:-/opt/hadoop}"
  [[ -x "${s_home}/bin/spark-submit" && -x "${h_home}/bin/hdfs" ]]
}

docker_available() {
  command -v docker >/dev/null 2>&1 && docker info >/dev/null 2>&1
}

if [[ "${MODE}" == "auto" ]]; then
  if ubuntu_native_available; then
    MODE="ubuntu"
  elif docker_available; then
    MODE="cluster"
  else
    MODE="local"
  fi
fi

if [[ "${MODE}" != "ubuntu" && "${MODE}" != "cluster" && "${MODE}" != "local" ]]; then
  echo "[ERROR] --mode must be one of: auto, ubuntu, cluster, local (got '${MODE}')" >&2
  exit 1
fi

if [[ "${SKIP_CRAWL}" -eq 0 && ! -f "${URLS_FILE}" ]]; then
  echo "[ERROR] Input URL file not found: ${URLS_FILE}" >&2
  exit 1
fi

URL_STEM="$(basename "${URLS_FILE}" .txt)"
RAW_JSONL="data/raw/${URL_STEM}_raw.jsonl"
CLEAN_JSONL="data/clean/${URL_STEM}_clean.jsonl"
STAGE3A_LOCAL_OUT="output/${URL_STEM}_per_doc_tfidf.jsonl"
STAGE3B_LOCAL_OUT="output/${URL_STEM}_merged_tfidf.jsonl"

mkdir -p data/raw data/clean output

PIPELINE_T0="$(date +%s)"

echo "======================================================================"
echo " Distributed Wikipedia Merged TF-IDF — End-to-End Pipeline (Task T21)"
echo "======================================================================"
echo " Mode          : ${MODE}"
echo " Input URLs    : ${URLS_FILE}"
echo " Crawl Workers : ${CRAWL_WORKERS}"

build_pyfiles_bundle() {
  local py_cmd="$1"
  local zip_out="/tmp/tfidf_cluster_modules.zip"
  "${py_cmd}" - "${REPO_ROOT}" "${zip_out}" <<'PYEOF'
import pathlib, sys, zipfile
root = pathlib.Path(sys.argv[1])
out = pathlib.Path(sys.argv[2])
pkgs = ("spark_jobs", "crawler", "preprocessor", "pipeline", "app")
with zipfile.ZipFile(out, "w", compression=zipfile.ZIP_DEFLATED) as zf:
    for pkg in pkgs:
        pkg_dir = root / pkg
        if pkg_dir.is_dir():
            for asset in sorted(pkg_dir.rglob("*")):
                if asset.is_file() and asset.suffix in (".py", ".txt"):
                    zf.write(asset, asset.relative_to(root).as_posix())
PYEOF
  echo "${zip_out}"
}

# ==============================================================================
# MODE U: REAL MULTI-HOST UBUNTU CLUSTER (1 MASTER NODE + 2 UBUNTU WORKER NODES)
# ==============================================================================
if [[ "${MODE}" == "ubuntu" ]]; then
  HOST_PY="$(detect_host_python)"
  SPARK_BIN="${SPARK_HOME:-/opt/spark}/bin/spark-submit"
  HDFS_BIN="${HADOOP_HOME:-/opt/hadoop}/bin/hdfs"
  MASTER_HOST="${MASTER_HOSTNAME:-master-node}"
  NAMENODE_URI="${HDFS_NAMENODE_URI:-hdfs://${MASTER_HOST}:9000}"
  SPARK_URI="${SPARK_MASTER_URI:-spark://${MASTER_HOST}:7077}"

  if [[ ! -x "${SPARK_BIN}" || ! -x "${HDFS_BIN}" ]]; then
    echo "[ERROR] Native Spark/Hadoop not found at ${SPARK_BIN} / ${HDFS_BIN}." >&2
    echo "        Run ./infra/ubuntu/cluster_ctl.sh deploy && ./infra/ubuntu/cluster_ctl.sh start first." >&2
    exit 1
  fi

  if [[ -z "${PARTITIONS}" ]]; then
    WORKER_CORES="${SPARK_WORKER_CORES:-2}"
    PARTITIONS=$((2 * WORKER_CORES * 2))
  fi

  PY_BUNDLE="$(build_pyfiles_bundle "${HOST_PY}")"
  SPARK_EXTRA_CONF=()
  if [[ -n "${MASTER_IP:-}" ]]; then
    SPARK_EXTRA_CONF+=(--conf "spark.driver.host=${MASTER_IP}" --conf "spark.driver.bindAddress=0.0.0.0")
  fi
  if [[ -n "${SPARK_DRIVER_PORT:-}" ]]; then
    SPARK_EXTRA_CONF+=(--conf "spark.driver.port=${SPARK_DRIVER_PORT}")
  fi
  if [[ -n "${SPARK_BLOCKMGR_PORT:-}" ]]; then
    SPARK_EXTRA_CONF+=(--conf "spark.blockManager.port=${SPARK_BLOCKMGR_PORT}")
  fi

  echo " HDFS NameNode : ${NAMENODE_URI}  (Web UI: http://${MASTER_IP:-localhost}:9870)"
  echo " Spark Master  : ${SPARK_URI}   (Web UI: http://${MASTER_IP:-localhost}:8080)"
  echo " RDD Partitions: ${PARTITIONS} (distributed across 2 Ubuntu Worker Nodes)"
  echo " Code Bundle   : ${PY_BUNDLE} (auto-shipped to both Worker Executors via --py-files)"

  "${HDFS_BIN}" dfs -mkdir -p /data/raw /data/clean /output

  if [[ "${SKIP_CRAWL}" -eq 0 ]]; then
    echo ""
    echo ">>> [Stage 1-2/4] Distributed Wikipedia Crawl & Offline NLP across 2 Ubuntu Worker Nodes..."
    "${SPARK_BIN}" \
      --master "${SPARK_URI}" \
      "${SPARK_EXTRA_CONF[@]}" \
      --py-files "${PY_BUNDLE}" \
      "${REPO_ROOT}/pipeline/crawl_to_hdfs.py" \
      --mode spark \
      --master "${SPARK_URI}" \
      --workers "${CRAWL_WORKERS}" \
      --input "${REPO_ROOT}/${URLS_FILE}" \
      --hdfs-dir "${NAMENODE_URI}/data/clean"
  else
    echo ""
    echo ">>> [Stage 1-2/4] --skip-crawl enabled; reusing ${NAMENODE_URI}/data/clean"
  fi

  echo ""
  echo ">>> [Stage 3A/4] Running PySpark Core TF-IDF DAG across 2 Ubuntu Worker Nodes..."
  "${SPARK_BIN}" \
    --master "${SPARK_URI}" \
    "${SPARK_EXTRA_CONF[@]}" \
    --py-files "${PY_BUNDLE}" \
    "${REPO_ROOT}/spark_jobs/tfidf_pipeline.py" \
    --input "${NAMENODE_URI}/data/clean" \
    --output "${NAMENODE_URI}/output/per_doc_tfidf" \
    --partitions "${PARTITIONS}" \
    --top "${TOP_K}" \
    --keep-ui-sec "${KEEP_UI_SEC}" \
    --overwrite

  echo ""
  echo ">>> [Stage 3B/4] Running PySpark Global Merged TF-IDF Aggregation across 2 Ubuntu Worker Nodes..."
  "${SPARK_BIN}" \
    --master "${SPARK_URI}" \
    "${SPARK_EXTRA_CONF[@]}" \
    --py-files "${PY_BUNDLE}" \
    "${REPO_ROOT}/spark_jobs/merge_tfidf.py" \
    --input "${NAMENODE_URI}/output/per_doc_tfidf" \
    --output "${NAMENODE_URI}/output/merged_tfidf" \
    --partitions "${PARTITIONS}" \
    --top "${TOP_K}" \
    --overwrite

  echo ""
  echo ">>> [HDFS Verification] Output partitions replicated across Ubuntu VPS DataNodes:"
  "${HDFS_BIN}" dfs -ls -h /output/per_doc_tfidf
  "${HDFS_BIN}" dfs -ls -h /output/merged_tfidf
  "${HDFS_BIN}" dfs -cat "/output/merged_tfidf/part-*" > "${STAGE3B_LOCAL_OUT}"
  echo "    Exported merged corpus snapshot to: ${STAGE3B_LOCAL_OUT}"
  echo "    Launch Live Web Search UI on Laptop Master:"
  echo "      python3 -m app.web_app --source ${NAMENODE_URI}/output/merged_tfidf --port ${WEB_SEARCH_PORT:-8765}"

# ==============================================================================
# MODE A: DISTRIBUTED DOCKER HDFS + APACHE SPARK CLUSTER (SINGLE MACHINE)
# ==============================================================================
elif [[ "${MODE}" == "cluster" ]]; then
  if ! docker ps --format '{{.Names}}' | grep -q '^namenode$' || \
     ! docker ps --format '{{.Names}}' | grep -q '^spark-master$'; then
    echo ""
    echo ">>> [Infra] Starting Docker Hadoop HDFS + Apache Spark cluster..."
    bash "${SCRIPT_DIR}/cluster_up.sh"
  fi

  if [[ -z "${PARTITIONS}" ]]; then
    WORKER_COUNT="$(docker ps --format '{{.Names}}' | grep -c '^spark-worker-' || true)"
    if [[ "${WORKER_COUNT}" -lt 1 ]]; then
      WORKER_COUNT=2
    fi
    CORES_PER_WORKER="$(docker exec spark-worker-1 printenv SPARK_WORKER_CORES 2>/dev/null || echo 1)"
    TOTAL_CORES=$((WORKER_COUNT * CORES_PER_WORKER))
    PARTITIONS=$((TOTAL_CORES * 2))
    if [[ "${PARTITIONS}" -lt 2 ]]; then
      PARTITIONS=2
    fi
  fi

  echo " Partitions    : ${PARTITIONS} (tuned to 2x Spark Worker CPU cores)"
  echo " HDFS Web UI   : http://localhost:9870"
  echo " Spark Master  : http://localhost:8080"
  echo " Spark DAG UI  : http://localhost:4040 (live during spark-submit)"

  docker exec namenode hdfs dfs -mkdir -p /data/raw /data/clean /output

  if [[ "${SKIP_CRAWL}" -eq 0 ]]; then
    echo ""
    echo ">>> [Stage 1-2/4] Running distributed crawl_to_hdfs pipeline..."
    docker exec spark-master python3 -m pipeline.crawl_to_hdfs \
      --input "/workspace/${URLS_FILE}"
  else
    echo ""
    echo ">>> [Stage 1-2/4] --skip-crawl enabled; using existing HDFS /data/clean dataset."
  fi

  echo ""
  echo ">>> [Stage 3A/4] Running PySpark Core TF-IDF DAG (Broadcast N + Combiner + Co-partitioned Join)..."
  docker exec spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 \
    /workspace/spark_jobs/tfidf_pipeline.py \
    --input hdfs://namenode:9000/data/clean \
    --output hdfs://namenode:9000/output/per_doc_tfidf \
    --partitions "${PARTITIONS}" \
    --top "${TOP_K}" \
    --keep-ui-sec "${KEEP_UI_SEC}" \
    --overwrite

  echo ""
  echo ">>> [Stage 3B/4] Running PySpark Global Merged TF-IDF Aggregation..."
  docker exec spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 \
    /workspace/spark_jobs/merge_tfidf.py \
    --input hdfs://namenode:9000/output/per_doc_tfidf \
    --output hdfs://namenode:9000/output/merged_tfidf \
    --partitions "${PARTITIONS}" \
    --top "${TOP_K}" \
    --overwrite

  echo ""
  echo ">>> [HDFS Verification] Output partitions persisted on HDFS (Replication=2):"
  bash "${SCRIPT_DIR}/hdfs_manage.sh" ls /output/per_doc_tfidf
  bash "${SCRIPT_DIR}/hdfs_manage.sh" ls /output/merged_tfidf

  docker exec namenode hdfs dfs -cat "/output/merged_tfidf/part-*" > "${STAGE3B_LOCAL_OUT}"
  echo "    Exported merged corpus index snapshot to: ${STAGE3B_LOCAL_OUT}"

# ==============================================================================
# MODE B: LOCAL PARTITIONED EXECUTION (FALLBACK WITHOUT CLUSTER)
# ==============================================================================
else
  HOST_PY="$(detect_host_python)"
  if [[ -z "${HOST_PY}" ]]; then
    echo "[ERROR] Python 3 interpreter not found in PATH." >&2
    exit 1
  fi

  if [[ -z "${PARTITIONS}" ]]; then
    PARTITIONS=4
  fi

  echo " Python        : ${HOST_PY}"
  echo " Partitions    : ${PARTITIONS} (simulating 1 Master + 2 Worker topology)"

  if [[ "${SKIP_CRAWL}" -eq 0 ]]; then
    "${HOST_PY}" -m pipeline.crawl_to_hdfs \
      --mode thread \
      --skip-hdfs \
      --input "${URLS_FILE}" \
      --local-clean-dir "data/clean/${URL_STEM}_shards"
    cat "data/clean/${URL_STEM}_shards"/part-*.jsonl > "${CLEAN_JSONL}"
  elif [[ ! -f "${CLEAN_JSONL}" ]]; then
    echo "[ERROR] --skip-crawl set, but ${CLEAN_JSONL} does not exist." >&2
    exit 1
  fi

  echo ""
  echo ">>> [Stage 3A/4] Running Stage 3A Co-Partitioned TF-IDF Pipeline..."
  "${HOST_PY}" -m spark_jobs.tfidf_pipeline \
    --engine local \
    --input "${CLEAN_JSONL}" \
    --output "${STAGE3A_LOCAL_OUT}" \
    --partitions "${PARTITIONS}" \
    --top "${TOP_K}" \
    --overwrite

  echo ""
  echo ">>> [Stage 3B/4] Running Stage 3B Global Merged TF-IDF Aggregation..."
  "${HOST_PY}" -m spark_jobs.merge_tfidf \
    --engine local \
    --input "${STAGE3A_LOCAL_OUT}" \
    --output "${STAGE3B_LOCAL_OUT}" \
    --partitions "${PARTITIONS}" \
    --top "${TOP_K}" \
    --overwrite
fi

PIPELINE_T1="$(date +%s)"
ELAPSED=$((PIPELINE_T1 - PIPELINE_T0))

echo ""
echo "======================================================================"
echo " Pipeline Completed Successfully in ${ELAPSED}s!"
echo " Merged TF-IDF Output : ${STAGE3B_LOCAL_OUT}"
echo "======================================================================"
