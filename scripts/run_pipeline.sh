#!/usr/bin/env bash
# ==============================================================================
# Task T21: End-to-End Distributed Wikipedia Merged TF-IDF Pipeline
# Flow: urls_200.txt -> Crawl & Clean -> HDFS (/data/clean) -> Spark Stage 3A
#       (TF-IDF DAG) -> Spark Stage 3B (Global Merged TF-IDF)
#
# Supports:
#   --mode cluster : Full Docker HDFS (NameNode + 2 DataNodes) + Spark (Master + Workers)
#   --mode local   : Pure-Python partitioned DAG fallback when Docker is unavailable
#   --mode auto    : Uses Docker cluster if `docker` daemon is reachable, else local
# ==============================================================================

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
cd "${REPO_ROOT}"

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
  --mode <auto|cluster|local>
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

docker_available() {
  command -v docker >/dev/null 2>&1 && docker info >/dev/null 2>&1
}

if [[ "${MODE}" == "auto" ]]; then
  if docker_available; then
    MODE="cluster"
  else
    MODE="local"
  fi
fi

if [[ "${MODE}" != "cluster" && "${MODE}" != "local" ]]; then
  echo "[ERROR] --mode must be one of: auto, cluster, local (got '${MODE}')" >&2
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

# ------------------------------------------------------------------------------
# Helper: Parallel Sharded Stage 1 Crawl + Stage 2 HTML/NLP Clean
# Executes inside `spark-master` container in cluster mode, or host Python in local mode.
# ------------------------------------------------------------------------------
run_parallel_crawl_and_clean() {
  local runner_mode="$1"
  local py_cmd="$2"

  local tmp_dir
  tmp_dir="$(mktemp -d "${REPO_ROOT}/data/raw/.shards_XXXXXX")"
  trap 'rm -rf "${tmp_dir}"' RETURN

  # Filter valid non-comment URLs and deduplicate exact lines while preserving order
  awk 'NF && $1 !~ /^#/ { gsub(/\r$/, ""); if (!seen[$0]++) print $0 }' "${URLS_FILE}" > "${tmp_dir}/clean_urls.txt"
  local total_urls
  total_urls="$(wc -l < "${tmp_dir}/clean_urls.txt" | tr -d ' ')"

  if [[ "${total_urls}" -eq 0 ]]; then
    echo "[ERROR] No valid URLs found in ${URLS_FILE}" >&2
    exit 1
  fi

  local workers="${CRAWL_WORKERS}"
  if [[ "${workers}" -gt "${total_urls}" ]]; then
    workers="${total_urls}"
  fi
  if [[ "${workers}" -lt 1 ]]; then
    workers=1
  fi

  echo ""
  echo ">>> [Stage 1/4] Crawling ${total_urls} Wikipedia pages across ${workers} parallel workers..."

  # Round-robin distribute URLs across worker shards for balanced page sizes
  for ((w = 0; w < workers; w++)); do
    awk -v idx="${w}" -v mod="${workers}" '(NR - 1) % mod == idx { print $0 }' \
      "${tmp_dir}/clean_urls.txt" > "${tmp_dir}/urls_part_${w}.txt"
  done

  local rel_tmp="data/raw/$(basename "${tmp_dir}")"
  local pids=()

  for ((w = 0; w < workers; w++)); do
    local shard_in="${rel_tmp}/urls_part_${w}.txt"
    local shard_out="${rel_tmp}/raw_part_${w}.jsonl"
    if [[ "${runner_mode}" == "cluster" ]]; then
      docker exec spark-master python3 -m crawler.wiki_fetcher \
        --input "/workspace/${shard_in}" \
        --output "/workspace/${shard_out}" \
        > "${tmp_dir}/worker_${w}.log" 2>&1 &
    else
      "${py_cmd}" -m crawler.wiki_fetcher \
        --input "${shard_in}" \
        --output "${shard_out}" \
        > "${tmp_dir}/worker_${w}.log" 2>&1 &
    fi
    pids+=("$!")
  done

  local failed_shards=0
  for pid in "${pids[@]}"; do
    if ! wait "${pid}"; then
      failed_shards=$((failed_shards + 1))
    fi
  done

  if [[ "${failed_shards}" -gt 0 ]]; then
    echo "[WARN] ${failed_shards} crawler shard(s) reported non-zero exit status. Check logs if needed."
  fi

  : > "${RAW_JSONL}"
  for ((w = 0; w < workers; w++)); do
    if [[ -f "${tmp_dir}/raw_part_${w}.jsonl" ]]; then
      cat "${tmp_dir}/raw_part_${w}.jsonl" >> "${RAW_JSONL}"
    fi
  done

  local raw_count
  raw_count="$(wc -l < "${RAW_JSONL}" | tr -d ' ')"
  echo "    Stage 1 complete: fetched ${raw_count}/${total_urls} HTTP-200 HTML pages -> ${RAW_JSONL}"

  echo ""
  echo ">>> [Stage 2/4] Parsing Wikipedia HTML & tokenizing clean NLP corpus..."
  if [[ "${runner_mode}" == "cluster" ]]; then
    docker exec spark-master python3 -m preprocessor.tokenizer \
      --input "/workspace/${RAW_JSONL}" \
      --output "/workspace/${CLEAN_JSONL}"
  else
    "${py_cmd}" -m preprocessor.tokenizer \
      --input "${RAW_JSONL}" \
      --output "${CLEAN_JSONL}"
  fi

  local clean_count
  clean_count="$(wc -l < "${CLEAN_JSONL}" | tr -d ' ')"
  echo "    Stage 2 complete: ${clean_count} unique non-empty CleanDocument records -> ${CLEAN_JSONL}"

  rm -rf "${tmp_dir}"
  trap - RETURN
}

# ==============================================================================
# MODE A: DISTRIBUTED DOCKER HDFS + APACHE SPARK CLUSTER
# ==============================================================================
if [[ "${MODE}" == "cluster" ]]; then
  if ! docker ps --format '{{.Names}}' | grep -q '^namenode$' || \
     ! docker ps --format '{{.Names}}' | grep -q '^spark-master$'; then
    echo ""
    echo ">>> [Infra] Starting Docker Hadoop HDFS + Apache Spark cluster..."
    bash "${SCRIPT_DIR}/cluster_up.sh"
  fi

  # Detect total active Spark Worker cores to tune RDD partitions (2x total cores)
  if [[ -z "${PARTITIONS}" ]]; then
    WORKER_COUNT="$(docker ps --format '{{.Names}}' | grep -c '^spark-worker-' || true)"
    if [[ "${WORKER_COUNT}" -lt 1 ]]; then
      WORKER_COUNT=3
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
    if [[ -f "pipeline/crawl_to_hdfs.py" ]]; then
      echo ""
      echo ">>> [Stage 1-2/4] Running distributed crawl_to_hdfs pipeline..."
      docker exec spark-master python3 -m pipeline.crawl_to_hdfs \
        --input "/workspace/${URLS_FILE}"
    else
      run_parallel_crawl_and_clean "cluster" ""
      echo ""
      echo ">>> [HDFS Ingest] Uploading Stage 2 CleanDocument JSONL to HDFS (/data/clean)..."
      docker exec namenode hdfs dfs -rm -f "/data/clean/*" >/dev/null 2>&1 || true
      bash "${SCRIPT_DIR}/hdfs_manage.sh" put "${CLEAN_JSONL}" "/data/clean/${URL_STEM}_clean.jsonl"
    fi
  else
    echo ""
    echo ">>> [Stage 1-2/4] --skip-crawl enabled; using existing HDFS /data/clean dataset."
  fi

  echo ""
  echo ">>> [Stage 3A/4] Running PySpark Core TF-IDF DAG (Broadcast N + Combiner + Co-partitioned Join)..."
  echo "    Monitor live Spark DAG stages & tasks at: http://localhost:4040"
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
# MODE B: LOCAL PARTITIONED EXECUTION (FALLBACK WITHOUT DOCKER DAEMON)
# ==============================================================================
else
  HOST_PY="$(detect_host_python)"
  if [[ -z "${HOST_PY}" ]]; then
    echo "[ERROR] Python 3 interpreter not found in PATH." >&2
    exit 1
  fi

  if [[ -z "${PARTITIONS}" ]]; then
    # Default to 6 partitions matching the 3-worker (2x cores) cluster topology
    PARTITIONS=6
  fi

  echo " Python        : ${HOST_PY}"
  echo " Partitions    : ${PARTITIONS} (simulating 2x3-core Spark Worker topology)"

  if [[ "${SKIP_CRAWL}" -eq 0 ]]; then
    run_parallel_crawl_and_clean "local" "${HOST_PY}"
  else
    if [[ ! -f "${CLEAN_JSONL}" ]]; then
      echo "[ERROR] --skip-crawl set, but ${CLEAN_JSONL} does not exist." >&2
      exit 1
    fi
    echo ""
    echo ">>> [Stage 1-2/4] --skip-crawl enabled; reusing ${CLEAN_JSONL}"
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
