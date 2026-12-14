"""Task T18: End-to-End Ingestion Pipeline (Distributed Crawler + NLP Cleaner -> HDFS).

Connects Stage 1 Distributed Wikipedia Crawler (`crawler.distributed_crawler` — Đoàn Việt)
with Stage 2 HTML Parser & NLP Preprocessor (`preprocessor.tokenizer` — Vũ Huyền) and
streams cleaned `CleanDocument` JSONL shards directly into Hadoop HDFS
(default: `hdfs://namenode:9000/data/clean`).

Supports three execution modes:
1. `--mode spark`  : Distributed Crawl + HTML/NLP Clean across Spark Workers (`mapPartitions`
                     + global `doc_id` `reduceByKey` barrier) writing directly to HDFS.
2. `--mode thread` : Multi-threaded `ThreadPoolExecutor` crawl + local NLP shard generation
                     (`data/clean/part-*.jsonl`) + automatic HDFS upload (via PySpark JVM
                     Hadoop `FileSystem`, native `hdfs dfs`, or `docker exec namenode`).
3. `--mode auto`   : Uses `spark` when PySpark is available inside the Spark container,
                     otherwise falls back to `thread`.
"""

from __future__ import annotations

import argparse
import glob
import json
import logging
import os
import shutil
import socket
import subprocess
import sys
import time
from pathlib import Path
from typing import Iterable, Iterator, Optional
from urllib.parse import urlparse

from crawler.distributed_crawler import (
    _spark_fetch_partition,
    _strip_internal_fields,
    crawl_with_threads,
    load_and_dedup_urls,
    write_jsonl_shards,
)
from crawler.wiki_fetcher import DEFAULT_TIMEOUT, DEFAULT_USER_AGENT
from preprocessor.tokenizer import CleanDocument, WikiTextPreprocessor

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("crawl_to_hdfs")

REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_NAMENODE_URI = os.environ.get("HDFS_NAMENODE_URI", "hdfs://namenode:9000")
DEFAULT_SPARK_MASTER_URI = os.environ.get("SPARK_MASTER_URI", "spark://spark-master:7077")
DEFAULT_HDFS_CLEAN_DIR = f"{DEFAULT_NAMENODE_URI}/data/clean"
DEFAULT_LOCAL_RAW_DIR = Path("data/raw")
DEFAULT_LOCAL_CLEAN_DIR = Path("data/clean")


# ============================================================================
# 1. Environment, Path Normalization & PySpark Discovery Helpers
# ============================================================================


def ensure_pyspark_importable() -> bool:
    """Ensure PySpark is importable, auto-discovering `/opt/spark/python` in Docker."""
    try:
        import pyspark  # noqa: F401

        return True
    except ImportError:
        pass

    spark_home = Path(os.environ.get("SPARK_HOME", "/opt/spark"))
    spark_python = spark_home / "python"
    if spark_python.is_dir():
        py4j_zips = sorted(glob.glob(str(spark_python / "lib" / "py4j-*-src.zip")))
        for entry in [str(spark_python), *py4j_zips]:
            if entry not in sys.path:
                sys.path.insert(0, entry)
        try:
            import pyspark  # noqa: F401

            return True
        except ImportError:
            return False

    return False


def normalize_hdfs_uri(
    target_dir: str,
    namenode_uri: str = DEFAULT_NAMENODE_URI,
) -> tuple[str, str]:
    """Normalize an HDFS URI or bare HDFS path into `(full_hdfs_uri, hdfs_path_only)`.

    Examples:
        'hdfs://namenode:9000/data/clean' -> ('hdfs://namenode:9000/data/clean', '/data/clean')
        '/data/wiki_clean'                -> ('hdfs://namenode:9000/data/wiki_clean', '/data/wiki_clean')
    """
    cleaned = target_dir.strip().rstrip("/")
    if not cleaned:
        cleaned = DEFAULT_HDFS_CLEAN_DIR

    base = namenode_uri.strip().rstrip("/")
    if cleaned.startswith("hdfs://"):
        parsed = urlparse(cleaned)
        hdfs_path = parsed.path or "/"
        return cleaned, hdfs_path

    if not cleaned.startswith("/"):
        cleaned = "/" + cleaned
    return f"{base}{cleaned}", cleaned


def is_tcp_reachable(host: str, port: int, timeout_sec: float = 1.0) -> bool:
    """Return True if `(host, port)` accepts a TCP connection within `timeout_sec`."""
    try:
        with socket.create_connection((host, port), timeout=timeout_sec):
            return True
    except OSError:
        return False


# ============================================================================
# 2. Pure Stage 1 -> Stage 2 Cleaning & Shard Serialization Functions
# ============================================================================


def prefer_direct_raw_record(rec_a: dict, rec_b: dict) -> dict:
    """Associative reducer preferring a direct (non-redirected) raw crawl record."""
    if rec_a.get("_was_redirected", False) and not rec_b.get("_was_redirected", False):
        return rec_b
    return rec_a


def clean_raw_partition(raw_records: Iterable[dict]) -> Iterator[CleanDocument]:
    """Transform an iterable/partition of Stage 1 raw dicts into Stage 2 `CleanDocument`s.

    Instantiates ONE `WikiTextPreprocessor` (and loads `stopwords.txt` once) per partition.
    """
    preprocessor = WikiTextPreprocessor()
    for raw_rec in raw_records:
        doc = preprocessor.transform_raw_record(raw_rec)
        if doc is not None:
            yield doc


def clean_and_dedup_raw_records(
    raw_records: Iterable[dict],
) -> tuple[list[CleanDocument], int]:
    """Clean Stage 1 raw records sequentially/locally, dropping empty & duplicate `doc_id`s.

    Returns:
        `(clean_documents, dropped_empty_or_duplicate_count)`
    """
    preprocessor = WikiTextPreprocessor()
    seen_doc_ids: set[str] = set()
    clean_docs: list[CleanDocument] = []
    dropped = 0

    for raw_rec in raw_records:
        doc = preprocessor.transform_raw_record(raw_rec)
        if doc is None or doc.doc_id in seen_doc_ids:
            dropped += 1
            continue
        seen_doc_ids.add(doc.doc_id)
        clean_docs.append(doc)

    return clean_docs, dropped


def load_raw_records_from_path(raw_input: Path) -> list[dict]:
    """Load Stage 1 `RawWikiPage` records from a JSONL file or directory of `part-*.jsonl`."""
    if raw_input.is_dir():
        files = sorted(raw_input.glob("part-*.jsonl")) or sorted(raw_input.glob("*.jsonl"))
    else:
        files = [raw_input]

    records: list[dict] = []
    for file_path in files:
        with file_path.open("r", encoding="utf-8") as fin:
            for line in fin:
                stripped = line.strip()
                if not stripped:
                    continue
                try:
                    obj = json.loads(stripped)
                    if isinstance(obj, dict):
                        records.append(obj)
                except json.JSONDecodeError:
                    logger.warning("Skipping malformed Stage 1 JSONL line in %s", file_path)
    return records


def write_clean_jsonl_shards(
    clean_docs: list[CleanDocument],
    output_dir: Path,
    num_shards: int = 4,
) -> list[Path]:
    """Write Stage 2 `CleanDocument` records into `part-00000.jsonl` shards (UTF-8, LF)."""
    output_dir.mkdir(parents=True, exist_ok=True)
    for stale_file in output_dir.glob("part-*"):
        if stale_file.is_file():
            stale_file.unlink()

    if not clean_docs:
        return []

    effective_shards = max(1, min(num_shards, len(clean_docs)))
    buckets: list[list[CleanDocument]] = [[] for _ in range(effective_shards)]
    for idx, doc in enumerate(clean_docs):
        buckets[idx % effective_shards].append(doc)

    written_paths: list[Path] = []
    for shard_idx, bucket in enumerate(buckets):
        shard_path = output_dir / f"part-{shard_idx:05d}.jsonl"
        with shard_path.open("w", encoding="utf-8", newline="\n") as fout:
            for doc in bucket:
                fout.write(doc.to_json_line() + "\n")
        written_paths.append(shard_path)

    return written_paths


# ============================================================================
# 3. HDFS Upload & Distributed Spark Crawl-Clean-Ingest Engine
# ============================================================================


def _jvm_delete_hdfs_path(sc: object, hdfs_uri: str) -> None:
    """Delete an existing HDFS directory via JVM Hadoop FileSystem (`overwrite`)."""
    jvm = sc._jvm  # type: ignore[attr-defined]
    hadoop_conf = sc._jsc.hadoopConfiguration()  # type: ignore[attr-defined]
    uri = jvm.java.net.URI(hdfs_uri)
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(uri, hadoop_conf)
    path = jvm.org.apache.hadoop.fs.Path(hdfs_uri)
    if fs.exists(path):
        fs.delete(path, True)


def upload_local_shards_to_hdfs(
    shard_paths: list[Path],
    hdfs_target_dir: str,
    namenode_container: str = "namenode",
) -> str:
    """Upload local `part-*.jsonl` shards into `hdfs_target_dir` using the best available transport.

    Transport priority:
    1. PySpark JVM Hadoop `FileSystem.copyFromLocalFile` (inside `spark-master` container).
    2. Native `hdfs dfs` CLI (inside `namenode` or native Hadoop host).
    3. `docker cp` + `docker exec <namenode> hdfs dfs -put` (from Windows/Linux/macOS host).
    """
    full_hdfs_uri, hdfs_path = normalize_hdfs_uri(hdfs_target_dir)
    if not shard_paths:
        logger.warning("No shard files to upload to %s", full_hdfs_uri)
        return "none"

    # Strategy 1: JVM Hadoop FileSystem via PySpark
    if ensure_pyspark_importable() and is_tcp_reachable("namenode", 9000, timeout_sec=1.5):
        from pyspark.sql import SparkSession

        spark = (
            SparkSession.builder.appName("USTH-HDFS-ShardUploader")
            .master("local[1]")
            .getOrCreate()
        )
        try:
            sc = spark.sparkContext
            jvm = sc._jvm
            hadoop_conf = sc._jsc.hadoopConfiguration()
            uri = jvm.java.net.URI(full_hdfs_uri)
            fs = jvm.org.apache.hadoop.fs.FileSystem.get(uri, hadoop_conf)
            dst_dir = jvm.org.apache.hadoop.fs.Path(full_hdfs_uri)
            if fs.exists(dst_dir):
                fs.delete(dst_dir, True)
            fs.mkdirs(dst_dir)

            for shard in shard_paths:
                src_path = jvm.org.apache.hadoop.fs.Path(str(shard.resolve()))
                dst_path = jvm.org.apache.hadoop.fs.Path(f"{full_hdfs_uri}/{shard.name}")
                fs.copyFromLocalFile(False, True, src_path, dst_path)

            logger.info(
                "Uploaded %d shard(s) -> %s via JVM Hadoop FileSystem",
                len(shard_paths),
                full_hdfs_uri,
            )
            return "jvm_hadoop_fs"
        finally:
            spark.stop()

    # Strategy 2: Native `hdfs` CLI in PATH
    if shutil.which("hdfs"):
        subprocess.run(["hdfs", "dfs", "-rm", "-r", "-f", hdfs_path], check=False)
        subprocess.run(["hdfs", "dfs", "-mkdir", "-p", hdfs_path], check=True)
        for shard in shard_paths:
            subprocess.run(
                ["hdfs", "dfs", "-put", "-f", str(shard), f"{hdfs_path}/{shard.name}"],
                check=True,
            )
        logger.info("Uploaded %d shard(s) -> %s via native hdfs CLI", len(shard_paths), full_hdfs_uri)
        return "native_hdfs_cli"

    # Strategy 3: Host `docker` CLI targeting `namenode` container (matches scripts/hdfs_manage.sh)
    if shutil.which("docker"):
        staging_dir = f"/tmp/crawl_to_hdfs_{os.getpid()}"
        subprocess.run(
            ["docker", "exec", namenode_container, "mkdir", "-p", staging_dir],
            check=True,
        )
        try:
            subprocess.run(
                ["docker", "exec", namenode_container, "hdfs", "dfs", "-rm", "-r", "-f", hdfs_path],
                check=False,
            )
            subprocess.run(
                ["docker", "exec", namenode_container, "hdfs", "dfs", "-mkdir", "-p", hdfs_path],
                check=True,
            )
            for shard in shard_paths:
                container_tmp = f"{staging_dir}/{shard.name}"
                subprocess.run(
                    ["docker", "cp", str(shard), f"{namenode_container}:{container_tmp}"],
                    check=True,
                )
                subprocess.run(
                    [
                        "docker",
                        "exec",
                        namenode_container,
                        "hdfs",
                        "dfs",
                        "-put",
                        "-f",
                        container_tmp,
                        f"{hdfs_path}/{shard.name}",
                    ],
                    check=True,
                )
        finally:
            subprocess.run(
                ["docker", "exec", namenode_container, "rm", "-rf", staging_dir],
                check=False,
            )

        logger.info(
            "Uploaded %d shard(s) -> %s via docker exec %s",
            len(shard_paths),
            full_hdfs_uri,
            namenode_container,
        )
        return "docker_namenode_cli"

    raise RuntimeError(
        f"Cannot reach HDFS ({full_hdfs_uri}): neither PySpark+NameNode, native 'hdfs' CLI, "
        "nor 'docker' CLI is available. Pass --skip-hdfs for local-only testing or start "
        "the Docker cluster with './scripts/cluster_up.sh'."
    )


def run_spark_crawl_and_clean_to_hdfs(
    unique_urls: list[str],
    hdfs_clean_uri: str,
    hdfs_raw_uri: Optional[str] = None,
    local_clean_dir: Optional[Path] = DEFAULT_LOCAL_CLEAN_DIR,
    master: Optional[str] = None,
    workers: int = 6,
    shards: int = 4,
    timeout: tuple[float, float] = DEFAULT_TIMEOUT,
    max_retries: int = 3,
    backoff_factor: float = 1.0,
    min_delay: float = 0.05,
    max_delay: float = 0.20,
    user_agent: str = DEFAULT_USER_AGENT,
) -> dict[str, int]:
    """Crawl URLs + parse HTML + filter NLP stopwords across Spark Workers and save directly to HDFS."""
    if not ensure_pyspark_importable():
        raise RuntimeError("PySpark is not available for --mode spark.")

    from pyspark import SparkConf
    from pyspark.sql import SparkSession

    resolved_master = master
    if not resolved_master:
        if is_tcp_reachable("spark-master", 7077, timeout_sec=1.0):
            resolved_master = DEFAULT_SPARK_MASTER_URI
        else:
            resolved_master = f"local[{max(1, workers)}]"

    conf = (
        SparkConf()
        .setAppName("USTH-Crawl-And-Clean-To-HDFS")
        .setMaster(resolved_master)
        .setExecutorEnv("PYTHONPATH", str(REPO_ROOT))
    )
    spark = SparkSession.builder.config(conf=conf).getOrCreate()
    sc = spark.sparkContext
    sc.setLogLevel("WARN")

    fetched_rdd = None
    dedup_raw_rdd = None
    clean_docs_rdd = None

    try:
        slices = max(1, min(workers, len(unique_urls))) if unique_urls else 1
        urls_rdd = sc.parallelize(unique_urls, numSlices=slices)

        fetched_rdd = urls_rdd.mapPartitions(
            lambda part: _spark_fetch_partition(
                part,
                user_agent=user_agent,
                timeout=timeout,
                max_retries=max_retries,
                backoff_factor=backoff_factor,
                min_delay=min_delay,
                max_delay=max_delay,
            )
        ).cache()

        raw_ok_count = int(fetched_rdd.count())
        failed_count = len(unique_urls) - raw_ok_count
        redirects_followed = int(
            fetched_rdd.filter(lambda rec: bool(rec.get("_was_redirected"))).count()
        )

        # Global post-redirect deduplication by canonical doc_id
        dedup_raw_rdd = (
            fetched_rdd.map(lambda rec: (rec["doc_id"], rec))
            .reduceByKey(prefer_direct_raw_record, numPartitions=slices)
            .map(lambda pair: _strip_internal_fields(pair[1]))
            .cache()
        )
        unique_raw_count = int(dedup_raw_rdd.count())
        redirect_dedup_dropped = raw_ok_count - unique_raw_count

        if hdfs_raw_uri:
            full_raw_uri, _ = normalize_hdfs_uri(hdfs_raw_uri)
            _jvm_delete_hdfs_path(sc, full_raw_uri)
            raw_shards = max(1, min(shards, unique_raw_count)) if unique_raw_count else 1
            (
                dedup_raw_rdd.map(lambda rec: json.dumps(rec, ensure_ascii=False))
                .coalesce(raw_shards)
                .saveAsTextFile(full_raw_uri)
            )
            logger.info("Persisted %d Stage 1 raw pages to %s", unique_raw_count, full_raw_uri)

        # Stage 2: Parallel HTML extraction & NLP tokenization on Spark Workers
        clean_docs_rdd = (
            dedup_raw_rdd.mapPartitions(clean_raw_partition)
            .map(lambda doc: (doc.doc_id, doc))
            .reduceByKey(lambda a, _b: a, numPartitions=slices)
            .map(lambda pair: pair[1])
            .cache()
        )

        clean_count = int(clean_docs_rdd.count())
        empty_dropped = unique_raw_count - clean_count

        full_clean_uri, _ = normalize_hdfs_uri(hdfs_clean_uri)
        _jvm_delete_hdfs_path(sc, full_clean_uri)
        clean_shards = max(1, min(shards, clean_count)) if clean_count else 1
        (
            clean_docs_rdd.map(lambda doc: doc.to_json_line())
            .coalesce(clean_shards)
            .saveAsTextFile(full_clean_uri)
        )
        logger.info(
            "Saved %d Stage 2 CleanDocument records across %d shard(s) -> %s",
            clean_count,
            clean_shards,
            full_clean_uri,
        )

        if local_clean_dir is not None:
            collected_docs = clean_docs_rdd.collect()
            write_clean_jsonl_shards(collected_docs, local_clean_dir, num_shards=shards)

        return {
            "failed_or_skipped": failed_count,
            "redirects_followed": redirects_followed,
            "redirect_dedup_dropped": redirect_dedup_dropped,
            "raw_unique_docs": unique_raw_count,
            "empty_after_clean_dropped": empty_dropped,
            "clean_unique_docs": clean_count,
        }
    finally:
        if clean_docs_rdd is not None:
            clean_docs_rdd.unpersist()
        if dedup_raw_rdd is not None:
            dedup_raw_rdd.unpersist()
        if fetched_rdd is not None:
            fetched_rdd.unpersist()
        spark.stop()


# ============================================================================
# 4. End-to-End Orchestrator, Self-Test & CLI
# ============================================================================


def run_crawl_to_hdfs_pipeline(
    input_urls_path: Optional[Path] = None,
    hdfs_clean_dir: str = DEFAULT_HDFS_CLEAN_DIR,
    hdfs_raw_dir: Optional[str] = None,
    local_raw_dir: Path = DEFAULT_LOCAL_RAW_DIR,
    local_clean_dir: Path = DEFAULT_LOCAL_CLEAN_DIR,
    raw_input_override: Optional[Path] = None,
    mode: str = "auto",
    master: Optional[str] = None,
    workers: int = 6,
    shards: int = 4,
    max_retries: int = 3,
    backoff_factor: float = 1.0,
    min_delay: float = 0.05,
    max_delay: float = 0.20,
    limit: int = 0,
    skip_hdfs: bool = False,
    metrics_out: Optional[Path] = Path("data/clean/ingest_metrics.json"),
) -> dict:
    """Orchestrate Stage 0 URLs -> Stage 1 Crawl -> Stage 2 Clean -> HDFS Upload."""
    t0 = time.perf_counter()
    full_clean_uri, _ = normalize_hdfs_uri(hdfs_clean_dir)

    resolved_mode = mode
    if resolved_mode == "auto":
        if (
            raw_input_override is None
            and not skip_hdfs
            and ensure_pyspark_importable()
            and is_tcp_reachable("namenode", 9000, timeout_sec=1.0)
        ):
            resolved_mode = "spark"
        else:
            resolved_mode = "thread"

    if raw_input_override is not None:
        raw_records = load_raw_records_from_path(raw_input_override)
        total_input_lines = len(raw_records)
        pre_dedup_dropped = 0
        urls_dispatched = len(raw_records)
        failed_count = 0
        redirects_followed = 0
        redirect_dedup_dropped = 0
        clean_docs, empty_dropped = clean_and_dedup_raw_records(raw_records)
        clean_shard_paths = write_clean_jsonl_shards(
            clean_docs, local_clean_dir, num_shards=shards
        )
        transport = (
            "skipped"
            if skip_hdfs
            else upload_local_shards_to_hdfs(clean_shard_paths, full_clean_uri)
        )
        raw_unique_docs = len(raw_records)
        clean_unique_docs = len(clean_docs)
    else:
        if input_urls_path is None:
            raise ValueError("input_urls_path is required unless --raw-input is set.")

        unique_urls, total_input_lines, pre_dedup_dropped = load_and_dedup_urls(
            input_urls_path, limit=limit
        )
        urls_dispatched = len(unique_urls)
        logger.info(
            "Ingestion Start | mode=%s | input=%s | unique_urls=%d (pre-dedup dropped=%d) | target=%s",
            resolved_mode,
            input_urls_path,
            urls_dispatched,
            pre_dedup_dropped,
            full_clean_uri if not skip_hdfs else str(local_clean_dir),
        )

        if resolved_mode == "spark" and not skip_hdfs:
            stats = run_spark_crawl_and_clean_to_hdfs(
                unique_urls=unique_urls,
                hdfs_clean_uri=full_clean_uri,
                hdfs_raw_uri=hdfs_raw_dir,
                local_clean_dir=local_clean_dir,
                master=master,
                workers=workers,
                shards=shards,
                max_retries=max_retries,
                backoff_factor=backoff_factor,
                min_delay=min_delay,
                max_delay=max_delay,
            )
            failed_count = stats["failed_or_skipped"]
            redirects_followed = stats["redirects_followed"]
            redirect_dedup_dropped = stats["redirect_dedup_dropped"]
            raw_unique_docs = stats["raw_unique_docs"]
            empty_dropped = stats["empty_after_clean_dropped"]
            clean_unique_docs = stats["clean_unique_docs"]
            transport = "spark_saveAsTextFile"
        elif resolved_mode in ("thread", "spark"):
            (
                raw_records,
                failed_count,
                redirects_followed,
                redirect_dedup_dropped,
            ) = crawl_with_threads(
                unique_urls,
                max_workers=workers,
                max_retries=max_retries,
                backoff_factor=backoff_factor,
                min_delay=min_delay,
                max_delay=max_delay,
            )
            raw_shard_paths = write_jsonl_shards(
                raw_records, local_raw_dir, num_shards=shards
            )
            clean_docs, empty_dropped = clean_and_dedup_raw_records(raw_records)
            clean_shard_paths = write_clean_jsonl_shards(
                clean_docs, local_clean_dir, num_shards=shards
            )
            raw_unique_docs = len(raw_records)
            clean_unique_docs = len(clean_docs)

            if skip_hdfs:
                transport = "skipped"
            else:
                if hdfs_raw_dir:
                    upload_local_shards_to_hdfs(raw_shard_paths, hdfs_raw_dir)
                transport = upload_local_shards_to_hdfs(
                    clean_shard_paths, full_clean_uri
                )
        else:
            raise ValueError(f"Unsupported mode: {resolved_mode}")

    elapsed_sec = round(time.perf_counter() - t0, 3)
    throughput = round(clean_unique_docs / elapsed_sec, 2) if elapsed_sec > 0 else 0.0

    summary = {
        "mode": resolved_mode,
        "hdfs_transport": transport,
        "input_file": str(input_urls_path or raw_input_override),
        "hdfs_clean_dir": full_clean_uri if not skip_hdfs else None,
        "local_clean_dir": str(local_clean_dir),
        "workers": workers,
        "shards": shards,
        "total_input_lines": total_input_lines,
        "pre_dedup_dropped": pre_dedup_dropped,
        "urls_dispatched": urls_dispatched,
        "failed_or_skipped": failed_count,
        "redirects_followed": redirects_followed,
        "redirect_dedup_dropped": redirect_dedup_dropped,
        "raw_unique_docs": raw_unique_docs,
        "empty_after_clean_dropped": empty_dropped,
        "clean_unique_docs": clean_unique_docs,
        "elapsed_sec": elapsed_sec,
        "throughput_docs_per_sec": throughput,
    }

    logger.info(
        "T18 Pipeline Complete in %.2fs (%.2f docs/s) | RawUnique=%d -> CleanUnique=%d "
        "(EmptyDropped=%d) | Transport=%s",
        elapsed_sec,
        throughput,
        raw_unique_docs,
        clean_unique_docs,
        empty_dropped,
        transport,
    )

    if metrics_out is not None:
        metrics_out.parent.mkdir(parents=True, exist_ok=True)
        metrics_out.write_text(
            json.dumps(summary, indent=2, ensure_ascii=False),
            encoding="utf-8",
        )

    return summary


def run_self_test() -> None:
    """Offline self-test verifying Crawler -> Preprocessor -> Sharded Stage 2 JSONL."""
    import tempfile

    sample_raw = [
        {
            "doc_id": "MapReduce",
            "url": "https://en.wikipedia.org/wiki/MapReduce",
            "status": 200,
            "html": (
                '<html><body><div id="mw-content-text"><div class="mw-parser-output">'
                '<table class="infobox"><tr><td>Noise</td></tr></table>'
                "<p>MapReduce processes big data on distributed clusters [1].</p>"
                "</div></div></body></html>"
            ),
        },
        {
            "doc_id": "Apache_Spark",
            "url": "https://en.wikipedia.org/wiki/Apache_Spark",
            "status": 200,
            "html": (
                '<html><body><div id="mw-content-text"><div class="mw-parser-output">'
                "<p>Apache Spark caches RDD partitions in memory across workers.</p>"
                "</div></div></body></html>"
            ),
        },
        # Empty boilerplate-only page must be dropped cleanly
        {
            "doc_id": "Empty_Stub",
            "url": "https://en.wikipedia.org/wiki/Empty_Stub",
            "status": 200,
            "html": '<html><body><div id="mw-navigation">Menu only</div></body></html>',
        },
    ]

    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        raw_file = tmp_path / "raw_sample.jsonl"
        with raw_file.open("w", encoding="utf-8", newline="\n") as f:
            for item in sample_raw:
                f.write(json.dumps(item, ensure_ascii=False) + "\n")

        clean_dir = tmp_path / "clean_shards"
        metrics_file = tmp_path / "metrics.json"
        summary = run_crawl_to_hdfs_pipeline(
            raw_input_override=raw_file,
            local_clean_dir=clean_dir,
            shards=2,
            skip_hdfs=True,
            metrics_out=metrics_file,
        )

        assert summary["clean_unique_docs"] == 2
        assert summary["empty_after_clean_dropped"] == 1
        shards_written = sorted(clean_dir.glob("part-*.jsonl"))
        assert len(shards_written) == 2

    full_uri, rel_path = normalize_hdfs_uri("/data/wiki_clean")
    assert full_uri == "hdfs://namenode:9000/data/wiki_clean"
    assert rel_path == "/data/wiki_clean"
    logger.info("Task T18 crawl_to_hdfs offline self-test: PASSED")


def parse_args(argv: Optional[list[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Task T18: Crawl Wikipedia URLs, clean HTML/NLP, and ingest Stage 2 JSONL into HDFS."
    )
    parser.add_argument(
        "--input",
        type=Path,
        default=Path("data/urls/urls_50.txt"),
        help="Input Wikipedia URL list (default: data/urls/urls_50.txt).",
    )
    parser.add_argument(
        "--hdfs-dir",
        type=str,
        default=DEFAULT_HDFS_CLEAN_DIR,
        help=(
            "Target HDFS directory for Stage 2 CleanDocument JSONL "
            "(default: hdfs://namenode:9000/data/clean; also accepts /data/wiki_clean)."
        ),
    )
    parser.add_argument(
        "--hdfs-raw-dir",
        type=str,
        default=None,
        help="Optional HDFS directory to also persist Stage 1 raw HTML JSONL (e.g. hdfs://namenode:9000/data/raw).",
    )
    parser.add_argument(
        "--local-raw-dir",
        type=Path,
        default=DEFAULT_LOCAL_RAW_DIR,
        help="Local staging directory for Stage 1 raw shards (default: data/raw).",
    )
    parser.add_argument(
        "--local-clean-dir",
        type=Path,
        default=DEFAULT_LOCAL_CLEAN_DIR,
        help="Local staging directory for Stage 2 clean shards (default: data/clean).",
    )
    parser.add_argument(
        "--raw-input",
        type=Path,
        default=None,
        help="Optional existing Stage 1 raw JSONL file/dir (skips live HTTP crawl).",
    )
    parser.add_argument(
        "--mode",
        choices=("auto", "spark", "thread"),
        default="auto",
        help="Execution engine: 'spark', 'thread', or 'auto' (default: auto).",
    )
    parser.add_argument(
        "--master",
        type=str,
        default=None,
        help="Optional Spark master URI override for --mode spark.",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=6,
        help="Concurrent crawler threads or Spark partitions (default: 6).",
    )
    parser.add_argument(
        "--shards",
        type=int,
        default=4,
        help="Number of Stage 2 part-*.jsonl output shards (default: 4).",
    )
    parser.add_argument(
        "--max-retries",
        type=int,
        default=3,
        help="Max HTTP retry attempts on 429/5xx/timeouts (default: 3).",
    )
    parser.add_argument(
        "--min-delay",
        type=float,
        default=0.05,
        help="Min polite jitter delay in seconds per request (default: 0.05).",
    )
    parser.add_argument(
        "--max-delay",
        type=float,
        default=0.20,
        help="Max polite jitter delay in seconds per request (default: 0.20).",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=0,
        help="Optional cap on unique URLs to crawl (0 = crawl all).",
    )
    parser.add_argument(
        "--skip-hdfs",
        action="store_true",
        help="Write local Stage 2 shards without uploading to HDFS (useful for offline testing).",
    )
    parser.add_argument(
        "--metrics-out",
        type=Path,
        default=Path("data/clean/ingest_metrics.json"),
        help="Path to write JSON ingestion benchmark summary.",
    )
    parser.add_argument(
        "--self-test",
        action="store_true",
        help="Run built-in offline verification suite.",
    )
    return parser.parse_args(argv)


def main(argv: Optional[list[str]] = None) -> int:
    args = parse_args(argv)
    if args.self_test:
        run_self_test()
        return 0

    run_crawl_to_hdfs_pipeline(
        input_urls_path=args.input,
        hdfs_clean_dir=args.hdfs_dir,
        hdfs_raw_dir=args.hdfs_raw_dir,
        local_raw_dir=args.local_raw_dir,
        local_clean_dir=args.local_clean_dir,
        raw_input_override=args.raw_input,
        mode=args.mode,
        master=args.master,
        workers=args.workers,
        shards=args.shards,
        max_retries=args.max_retries,
        min_delay=args.min_delay,
        max_delay=args.max_delay,
        limit=args.limit,
        skip_hdfs=args.skip_hdfs,
        metrics_out=args.metrics_out,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
