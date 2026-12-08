"""
Distributed Wikipedia Crawler (Stage 1: Ingestion -> data/raw/part-*.jsonl).

Supports two parallel execution engines:
  1. --mode thread : Local ThreadPoolExecutor with per-thread WikiFetcher sessions
  2. --mode spark  : PySpark RDD mapPartitions across cluster Workers + reduceByKey dedup

Enforces two-stage deduplication (pre-fetch URL normalization + post-redirect canonical doc_id)
so corpus size N in IDF(t) = ln(N / DF(t)) remains globally consistent.
"""

from __future__ import annotations

import argparse
import json
import logging
import random
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Iterable, Iterator, Optional
from urllib.parse import unquote, urldefrag, urljoin, urlparse

from crawler.wiki_fetcher import (
    DEFAULT_TIMEOUT,
    DEFAULT_USER_AGENT,
    WikiFetcher,
    normalize_url,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("distributed_crawler")

# MediaWiki renders #REDIRECT targets with HTTP 200 and sets <link rel="canonical" href="...">
_CANONICAL_LINK_RE = re.compile(
    r'<link\b(?=[^>]*\brel=["\']canonical["\'])(?=[^>]*\bhref=["\']([^"\']+)["\'])[^>]*>',
    re.IGNORECASE,
)


# ---------------------------------------------------------------------------
# Canonical Slug & Redirect Metadata Helpers
# ---------------------------------------------------------------------------


def extract_canonical_url(html: str, fallback_url: str) -> str:
    """
    Extract the canonical Wikipedia URL from <link rel="canonical" href="...">
    in the HTML <head>. Handles MediaWiki #REDIRECT pages that return HTTP 200
    without changing response.url, falling back to fallback_url (response.url).
    """
    if html:
        match = _CANONICAL_LINK_RE.search(html[:32768])
        if match:
            raw_canonical = match.group(1).strip()
            if raw_canonical:
                resolved = urljoin(fallback_url, raw_canonical)
                cleaned = normalize_url(resolved)
                if cleaned:
                    return cleaned
    return normalize_url(fallback_url)


def canonical_doc_id(url: str, fallback: str = "") -> str:
    """
    Extract canonical Wikipedia article slug after '/wiki/', preserving
    subpaths like 'TCP/IP' or 'GNU/Linux', stripping #fragments, and decoding %XX.
    """
    clean, _ = urldefrag(url.strip())
    parsed = urlparse(clean)
    if "/wiki/" in parsed.path:
        slug = parsed.path.split("/wiki/", 1)[1].strip("/")
        if slug:
            return unquote(slug)
    return fallback or clean


def _attach_redirect_metadata(requested_url: str, record: dict) -> dict:
    """
    Resolve the true canonical URL (via HTTP response.url + HTML rel="canonical")
    and compare against requested_url to detect both HTTP 3xx and MediaWiki redirects.
    """
    http_url = normalize_url(record.get("url") or requested_url).rstrip("/")
    canonical_url = extract_canonical_url(
        record.get("html", ""), http_url
    ).rstrip("/")
    req_norm = normalize_url(requested_url).rstrip("/")
    doc_id = canonical_doc_id(canonical_url, fallback=record.get("doc_id", ""))

    enriched = dict(record)
    enriched["url"] = canonical_url
    enriched["doc_id"] = doc_id
    enriched["_requested_url"] = req_norm
    enriched["_was_redirected"] = (
        unquote(canonical_url).replace(" ", "_") != unquote(req_norm).replace(" ", "_")
    )
    return enriched


def _strip_internal_fields(record: dict) -> dict:
    """Remove internal '_' tracking fields so JSONL matches Stage 1 Data Contract."""
    return {
        "doc_id": record["doc_id"],
        "url": record["url"],
        "status": record["status"],
        "html": record["html"],
    }


# ---------------------------------------------------------------------------
# Stage 1 Deduplication: Pre-Fetch URL Normalization & Filtering
# ---------------------------------------------------------------------------


def load_and_dedup_urls(
    input_path: Path, limit: int = 0
) -> tuple[list[str], int, int]:
    """
    Read URLs from a text file, normalize each URL, and drop duplicate URLs
    before making any HTTP requests.

    Returns:
        (unique_urls, total_non_empty_lines, pre_dedup_dropped_count)
    """
    raw_lines = input_path.read_text(encoding="utf-8").splitlines()
    seen_urls: set[str] = set()
    unique_urls: list[str] = []
    total_non_empty = 0
    pre_dedup_dropped = 0

    for line in raw_lines:
        if not line.strip():
            continue
        total_non_empty += 1

        clean = normalize_url(line).rstrip("/")
        if not clean:
            continue

        canonical_key = unquote(clean).replace(" ", "_")
        if canonical_key in seen_urls:
            pre_dedup_dropped += 1
            continue

        seen_urls.add(canonical_key)
        unique_urls.append(clean)

        if limit > 0 and len(unique_urls) >= limit:
            break

    return unique_urls, total_non_empty, pre_dedup_dropped


# ---------------------------------------------------------------------------
# Engine A: Local ThreadPoolExecutor (Thread-Local Connection Pooling)
# ---------------------------------------------------------------------------


def crawl_with_threads(
    urls: list[str],
    max_workers: int = 6,
    timeout: tuple[float, float] = DEFAULT_TIMEOUT,
    max_retries: int = 3,
    backoff_factor: float = 1.0,
    min_delay: float = 0.05,
    max_delay: float = 0.20,
    user_agent: str = DEFAULT_USER_AGENT,
) -> tuple[list[dict], int, int, int]:
    """
    Fetch URLs concurrently using a bounded ThreadPoolExecutor.
    Each thread maintains its own WikiFetcher (requests.Session) via threading.local().

    Returns:
        (deduped_records, failed_or_skipped_count, redirects_followed, redirect_dedup_dropped)
    """
    thread_local = threading.local()
    created_fetchers: list[WikiFetcher] = []
    fetchers_lock = threading.Lock()

    def _get_thread_fetcher() -> WikiFetcher:
        fetcher: Optional[WikiFetcher] = getattr(thread_local, "fetcher", None)
        if fetcher is None:
            fetcher = WikiFetcher(
                user_agent=user_agent,
                timeout=timeout,
                max_retries=max_retries,
                backoff_factor=backoff_factor,
            )
            thread_local.fetcher = fetcher
            with fetchers_lock:
                created_fetchers.append(fetcher)
        return fetcher

    def _worker_task(url: str) -> Optional[dict]:
        # Polite random jitter avoids synchronized bursts (thundering herd)
        if max_delay > 0:
            time.sleep(random.uniform(min_delay, max_delay))
        rec = _get_thread_fetcher().fetch(url)
        if rec is None:
            return None
        return _attach_redirect_metadata(url, rec)

    raw_records: list[dict] = []
    failed_count = 0
    total_tasks = len(urls)

    try:
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            future_to_url = {
                executor.submit(_worker_task, url): url for url in urls
            }
            for completed_idx, future in enumerate(
                as_completed(future_to_url), start=1
            ):
                try:
                    record = future.result()
                    if record is not None:
                        raw_records.append(record)
                    else:
                        failed_count += 1
                except Exception as exc:  # Defensive catch-all per URL
                    failed_count += 1
                    logger.error(
                        "Unexpected worker error on %s: %s",
                        future_to_url[future],
                        exc,
                    )

                if completed_idx % 50 == 0 or completed_idx == total_tasks:
                    logger.info(
                        "Progress: %d/%d URLs processed (OK: %d, Failed/Skipped: %d)",
                        completed_idx,
                        total_tasks,
                        len(raw_records),
                        failed_count,
                    )
    finally:
        for fetcher in created_fetchers:
            fetcher.close()

    redirects_followed = sum(1 for rec in raw_records if rec["_was_redirected"])

    # Stage 2 Deduplication: Detect & count canonical post-redirect collisions
    kept_by_doc_id: dict[str, dict] = {}
    redirect_dedup_dropped = 0

    for record in raw_records:
        doc_id = record["doc_id"]
        if doc_id not in kept_by_doc_id:
            kept_by_doc_id[doc_id] = record
            continue

        existing = kept_by_doc_id[doc_id]
        # Prefer keeping the direct (non-redirected) record when available
        if existing["_was_redirected"] and not record["_was_redirected"]:
            dropped = existing
            kept_by_doc_id[doc_id] = record
        else:
            dropped = record

        redirect_dedup_dropped += 1
        logger.info(
            "Dropped redirect duplicate: %s -> %s (doc_id='%s')",
            dropped["_requested_url"],
            dropped["url"],
            doc_id,
        )

    deduped_records = [
        _strip_internal_fields(rec) for rec in kept_by_doc_id.values()
    ]
    return (
        deduped_records,
        failed_count,
        redirects_followed,
        redirect_dedup_dropped,
    )


# ---------------------------------------------------------------------------
# Engine B: Apache Spark Distributed Workers (mapPartitions + reduceByKey)
# ---------------------------------------------------------------------------


def _spark_fetch_partition(
    url_iter: Iterable[str],
    user_agent: str,
    timeout: tuple[float, float],
    max_retries: int,
    backoff_factor: float,
    min_delay: float,
    max_delay: float,
) -> Iterator[dict]:
    """
    Executed inside each Spark Worker partition.
    Opens ONE WikiFetcher HTTP session per partition to reuse TCP connections.
    """
    fetcher = WikiFetcher(
        user_agent=user_agent,
        timeout=timeout,
        max_retries=max_retries,
        backoff_factor=backoff_factor,
    )
    try:
        for url in url_iter:
            if max_delay > 0:
                time.sleep(random.uniform(min_delay, max_delay))
            record = fetcher.fetch(url)
            if record is not None:
                yield _attach_redirect_metadata(url, record)
    finally:
        fetcher.close()


def crawl_with_spark(
    urls: list[str],
    num_partitions: int = 6,
    timeout: tuple[float, float] = DEFAULT_TIMEOUT,
    max_retries: int = 3,
    backoff_factor: float = 1.0,
    min_delay: float = 0.05,
    max_delay: float = 0.20,
    user_agent: str = DEFAULT_USER_AGENT,
    hdfs_output_uri: Optional[str] = None,
    num_shards: int = 4,
) -> tuple[list[dict], int, int, int]:
    """
    Distribute URLs across Spark Workers using RDD mapPartitions, then perform
    cluster-wide doc_id deduplication via a reduceByKey shuffle barrier.

    If hdfs_output_uri is provided (e.g., 'hdfs://namenode:9000/data/raw'),
    writes JSONL shards directly to HDFS and returns ([], failed_count, redirects_followed, dedup_dropped).
    Otherwise collects deduplicated records to the driver for local shard writing.
    """
    from pyspark import SparkConf, SparkContext

    conf = SparkConf().setAppName("USTH-Distributed-Wiki-Crawler")
    sc = SparkContext.getOrCreate(conf=conf)

    slices = max(1, min(num_partitions, len(urls))) if urls else 1
    urls_rdd = sc.parallelize(urls, numSlices=slices)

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

    raw_ok_count = fetched_rdd.count()
    failed_count = len(urls) - raw_ok_count
    redirects_followed = fetched_rdd.filter(lambda rec: rec["_was_redirected"]).count()

    def _prefer_direct_record(rec_a: dict, rec_b: dict) -> dict:
        if rec_a["_was_redirected"] and not rec_b["_was_redirected"]:
            return rec_b
        return rec_a

    # Shuffle Barrier: deduplicate globally across all workers by canonical doc_id
    deduped_rdd = (
        fetched_rdd.map(lambda rec: (rec["doc_id"], rec))
        .reduceByKey(_prefer_direct_record)
        .map(lambda pair: _strip_internal_fields(pair[1]))
        .cache()
    )

    unique_ok_count = deduped_rdd.count()
    redirect_dedup_dropped = raw_ok_count - unique_ok_count

    if hdfs_output_uri:
        target_shards = (
            max(1, min(num_shards, unique_ok_count)) if unique_ok_count else 1
        )
        (
            deduped_rdd.map(lambda rec: json.dumps(rec, ensure_ascii=False))
            .coalesce(target_shards)
            .saveAsTextFile(hdfs_output_uri)
        )
        fetched_rdd.unpersist()
        deduped_rdd.unpersist()
        return [], failed_count, redirects_followed, redirect_dedup_dropped

    records = deduped_rdd.collect()
    fetched_rdd.unpersist()
    deduped_rdd.unpersist()
    return records, failed_count, redirects_followed, redirect_dedup_dropped


# ---------------------------------------------------------------------------
# Output Writer: Sharded JSONL (part-00000.jsonl, part-00001.jsonl, ...)
# ---------------------------------------------------------------------------


def write_jsonl_shards(
    records: list[dict], output_dir: Path, num_shards: int = 4
) -> list[Path]:
    """
    Write deduplicated records into numbered part-00000.jsonl shards matching
    Stage 1 of docs/data_contract.md. Removes stale part-*.jsonl files first.
    """
    output_dir.mkdir(parents=True, exist_ok=True)

    # Clean old shards so stale files never mix with a fresh crawl
    for stale_file in output_dir.glob("part-*.jsonl"):
        stale_file.unlink()

    if not records:
        return []

    effective_shards = max(1, min(num_shards, len(records)))
    buckets: list[list[dict]] = [[] for _ in range(effective_shards)]
    for idx, record in enumerate(records):
        buckets[idx % effective_shards].append(record)

    written_paths: list[Path] = []
    for shard_idx, bucket in enumerate(buckets):
        shard_path = output_dir / f"part-{shard_idx:05d}.jsonl"
        with shard_path.open("w", encoding="utf-8") as f:
            for record in bucket:
                f.write(json.dumps(record, ensure_ascii=False) + "\n")
        written_paths.append(shard_path)

    return written_paths


# ---------------------------------------------------------------------------
# End-to-End Orchestrator & CLI
# ---------------------------------------------------------------------------


def run_distributed_crawl(
    input_path: Path,
    output_dir: str = "data/raw",
    mode: str = "thread",
    workers: int = 6,
    shards: int = 4,
    max_retries: int = 3,
    backoff_factor: float = 1.0,
    min_delay: float = 0.05,
    max_delay: float = 0.20,
    limit: int = 0,
    metrics_out: Optional[Path] = None,
) -> dict:
    """
    Execute the complete Stage 1 distributed crawl and return benchmark metrics.
    """
    start_time = time.perf_counter()

    unique_urls, total_non_empty, pre_dedup_dropped = load_and_dedup_urls(
        input_path, limit=limit
    )
    logger.info(
        "Loaded %d URLs (%d unique after pre-dedup; dropped %d URL duplicates)",
        total_non_empty,
        len(unique_urls),
        pre_dedup_dropped,
    )

    is_hdfs_target = output_dir.startswith("hdfs://")
    if is_hdfs_target and mode != "spark":
        raise ValueError(
            "Direct 'hdfs://' output_dir requires --mode spark. "
            "Use a local directory (e.g., data/raw) for --mode thread."
        )

    if mode == "thread":
        (
            records,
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
        shard_paths = write_jsonl_shards(
            records, Path(output_dir), num_shards=shards
        )
        final_docs = len(records)
    elif mode == "spark":
        (
            records,
            failed_count,
            redirects_followed,
            redirect_dedup_dropped,
        ) = crawl_with_spark(
            unique_urls,
            num_partitions=workers,
            max_retries=max_retries,
            backoff_factor=backoff_factor,
            min_delay=min_delay,
            max_delay=max_delay,
            hdfs_output_uri=output_dir if is_hdfs_target else None,
            num_shards=shards,
        )
        if is_hdfs_target:
            shard_paths = []
            final_docs = len(unique_urls) - failed_count - redirect_dedup_dropped
        else:
            shard_paths = write_jsonl_shards(
                records, Path(output_dir), num_shards=shards
            )
            final_docs = len(records)
    else:
        raise ValueError(f"Unsupported mode '{mode}'. Choose 'thread' or 'spark'.")

    elapsed_sec = round(time.perf_counter() - start_time, 3)
    throughput = round(final_docs / elapsed_sec, 2) if elapsed_sec > 0 else 0.0

    summary = {
        "mode": mode,
        "workers_or_partitions": workers,
        "input_file": str(input_path),
        "output_dir": output_dir,
        "shards_written": len(shard_paths) if shard_paths else shards,
        "total_input_lines": total_non_empty,
        "pre_dedup_dropped": pre_dedup_dropped,
        "urls_dispatched": len(unique_urls),
        "failed_or_skipped": failed_count,
        "redirects_followed": redirects_followed,
        "redirect_dedup_dropped": redirect_dedup_dropped,
        "final_unique_docs": final_docs,
        "elapsed_sec": elapsed_sec,
        "throughput_docs_per_sec": throughput,
    }

    logger.info(
        "Crawl finished in %.2fs (%.2f docs/s) | Unique Docs: %d | "
        "Pre-Dedup Dropped: %d | Redirects Followed: %d | "
        "Redirect-Dedup Dropped: %d | Failed/Skipped: %d",
        elapsed_sec,
        throughput,
        final_docs,
        pre_dedup_dropped,
        redirects_followed,
        redirect_dedup_dropped,
        failed_count,
    )

    if metrics_out is not None:
        metrics_out.parent.mkdir(parents=True, exist_ok=True)
        metrics_out.write_text(
            json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8"
        )
        logger.info("Saved crawl metrics to %s", metrics_out)

    return summary


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Distributed Wikipedia Crawler with 2-stage deduplication and sharded JSONL output."
    )
    parser.add_argument(
        "--input",
        type=Path,
        required=True,
        help="Path to input URL list (e.g., data/urls/test_50.txt).",
    )
    parser.add_argument(
        "--output-dir",
        type=str,
        default="data/raw",
        help="Output directory for part-*.jsonl shards (local path or hdfs:// URI in spark mode).",
    )
    parser.add_argument(
        "--mode",
        choices=["thread", "spark"],
        default="thread",
        help="Parallel execution engine: 'thread' (local) or 'spark' (cluster).",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=6,
        help="Number of concurrent threads (thread mode) or RDD partitions (spark mode).",
    )
    parser.add_argument(
        "--shards",
        type=int,
        default=4,
        help="Number of output part-*.jsonl shard files to write.",
    )
    parser.add_argument(
        "--max-retries",
        type=int,
        default=3,
        help="Max HTTP retry attempts for 429/5xx/timeout errors.",
    )
    parser.add_argument(
        "--min-delay",
        type=float,
        default=0.05,
        help="Minimum polite jitter delay (seconds) before each request.",
    )
    parser.add_argument(
        "--max-delay",
        type=float,
        default=0.20,
        help="Maximum polite jitter delay (seconds) before each request.",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=0,
        help="Optional cap on unique URLs to crawl (0 = crawl all).",
    )
    parser.add_argument(
        "--metrics-out",
        type=Path,
        default=Path("data/raw/crawl_metrics.json"),
        help="Optional path to save JSON benchmark metrics.",
    )
    args = parser.parse_args()

    run_distributed_crawl(
        input_path=args.input,
        output_dir=args.output_dir,
        mode=args.mode,
        workers=args.workers,
        shards=args.shards,
        max_retries=args.max_retries,
        min_delay=args.min_delay,
        max_delay=args.max_delay,
        limit=args.limit,
        metrics_out=args.metrics_out,
    )


if __name__ == "__main__":
    main()