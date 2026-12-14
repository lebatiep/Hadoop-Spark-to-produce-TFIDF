"""Stage 3A (Part 2 - Task T15): Distributed Merged-TF × Corpus-IDF Pipeline in PySpark.

Implements Dr. Tran Giang Son's Pooled/Merged TF-IDF specification directly on top of
`spark_jobs.tf_stage` (Task T10) without intermediate disk writes:

1. All N valid documents are pooled into 1 virtual merged corpus of total length:
       L_total      = sum_{d=1..N} total_terms(d)
       count(t)     = sum_{d=1..N} count(t in d)
       TF_merged(t) = count(t) / L_total                 [from spark_jobs.tf_stage]

2. Document Frequency DF(t) and natural-log IDF(t) are computed across the N distinct
   Wikipedia documents so ubiquitous corpus-wide words are penalized to 0.0:
       DF(t)        = number of distinct documents d containing term t
       IDF(t)       = ln(N / DF(t))                      [Python math.log(N / df)]

3. Global Merged TF-IDF score for term t (and additive per-document contribution):
       TF-IDF(t)        = TF_merged(t) * IDF(t)
       doc_tfidf(t, d)  = (count(t in d) / L_total) * IDF(t)
   (Satisfying the exact identity: sum_{d} doc_tfidf(t, d) == TF-IDF(t).)

Key Distributed Spark Optimizations:
- Broadcast Variable `sc.broadcast((N, L_total))` ships corpus stats once per Worker.
- Map-side Combiner (`reduceByKey`) collapses repeated tokens inside Executor RAM.
- Co-partitioned In-Memory Caching (`.partitionBy(P).cache()`): co-locates Merged TF,
  DF/IDF, and document postings by `term` on the same Worker for Zero-Reshuffle Joins.
"""

from __future__ import annotations

import argparse
import json
import logging
import math
import operator
import os
import sys
import time
from collections import Counter, defaultdict
from pathlib import Path
from typing import TYPE_CHECKING, Iterable, Iterator, Tuple

_REPO_ROOT = str(Path(__file__).resolve().parents[1])
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)

from spark_jobs.tf_stage import (
    compute_corpus_stats,
    compute_tf_rdd,
    create_spark_session,
    delete_output_path_if_exists,
    keep_first_doc,
    load_deduplicated_docs_rdd,
    parse_clean_doc_line,
)

if TYPE_CHECKING:
    from pyspark import RDD, SparkContext

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("tfidf_pipeline")

_DEFAULT_NAMENODE = os.environ.get("HDFS_NAMENODE_URI", "hdfs://namenode:9000").rstrip("/")
DEFAULT_HDFS_CLEAN_INPUT = f"{_DEFAULT_NAMENODE}/data/clean"
DEFAULT_HDFS_PER_DOC_OUTPUT = f"{_DEFAULT_NAMENODE}/output/per_doc_tfidf"
DEFAULT_LOCAL_MOCK_INPUT = "data/mock/mock_clean_10.jsonl"

# Flat tuple layout:
# (term, doc_id, doc_count, global_count, total_terms, merged_tf, df, idf, merged_tfidf, doc_tfidf)
TFIDFRecord = Tuple[str, str, int, int, int, float, int, float, float, float]


# ============================================================================
# 1. Pure Worker Functions (Top-level, stateless, safe for PySpark cloudpickle)
# ============================================================================


def emit_doc_term_postings(
    doc_pair: tuple[str, list[str]],
) -> Iterator[tuple[str, tuple[str, int]]]:
    """Emit `(term, (doc_id, count_in_doc))` for each distinct term in one document."""
    doc_id, tokens = doc_pair
    if not tokens:
        return
    for term, doc_count in Counter(tokens).items():
        yield (term, (doc_id, int(doc_count)))


def to_term_keyed_merged_tf(
    record: tuple[str, int, int, float],
) -> tuple[str, tuple[int, int, float]]:
    """Key a `TFRecord` `(term, global_count, total_terms, merged_tf)` by `term`."""
    term, global_count, total_terms, merged_tf = record
    return (term, (int(global_count), int(total_terms), float(merged_tf)))


def compute_idf_from_df(num_docs: int, doc_freq: int) -> float:
    """Compute unified natural-logarithm `IDF(t) = ln(N / DF(t))` in IEEE-754 float64.

    When `doc_freq == num_docs`, `math.log(1.0)` returns `0.0` exactly.
    """
    if num_docs <= 0 or doc_freq <= 0:
        raise ValueError(f"Invalid corpus counts: N={num_docs}, df={doc_freq}")
    return math.log(float(num_docs) / float(doc_freq))


def build_term_stats_value(
    joined_stats: tuple[tuple[int, int, float], int],
    num_docs: int,
) -> tuple[int, int, float, int, float, float]:
    """Combine `(global_count, total_terms, merged_tf)` + `df` into term-level TF-IDF."""
    (global_count, total_terms, merged_tf), df_val = joined_stats
    idf_score = compute_idf_from_df(num_docs, df_val)
    merged_tfidf = float(merged_tf) * float(idf_score)
    return (
        int(global_count),
        int(total_terms),
        float(merged_tf),
        int(df_val),
        float(idf_score),
        float(merged_tfidf),
    )


def build_tfidf_record(
    joined_posting: tuple[
        str,
        tuple[tuple[str, int], tuple[int, int, float, int, float, float]],
    ],
) -> TFIDFRecord:
    """Build flat `TFIDFRecord` pairing a document posting with term-level Merged TF-IDF."""
    term, ((doc_id, doc_count), (global_count, total_terms, merged_tf, df_val, idf_score, merged_tfidf)) = (
        joined_posting
    )
    doc_tfidf = (float(doc_count) / float(total_terms)) * float(idf_score)
    return (
        term,
        doc_id,
        int(doc_count),
        int(global_count),
        int(total_terms),
        float(merged_tf),
        int(df_val),
        float(idf_score),
        float(merged_tfidf),
        float(doc_tfidf),
    )


def format_tfidf_json_line(record: TFIDFRecord) -> str:
    """Serialize a `TFIDFRecord` into Stage 3A JSONL (full IEEE-754 float64 precision)."""
    (
        term,
        doc_id,
        doc_count,
        global_count,
        total_terms,
        merged_tf,
        df_val,
        idf_score,
        merged_tfidf,
        doc_tfidf,
    ) = record
    payload = {
        "term": term,
        "doc_id": doc_id,
        "doc_count": doc_count,
        "count": global_count,
        "total_terms": total_terms,
        "tf": merged_tf,
        "df": df_val,
        "idf": idf_score,
        "tfidf": merged_tfidf,
        "doc_tfidf": doc_tfidf,
    }
    return json.dumps(payload, ensure_ascii=False)


# ============================================================================
# 2. Distributed PySpark RDD DAG (Broadcast + Cache + Co-Partitioned Join)
# ============================================================================


def hdfs_path_exists_and_nonempty(sc: SparkContext, hdfs_uri: str) -> bool:
    """Return True if `hdfs_uri` exists on HDFS and contains at least one file."""
    try:
        jvm = sc._jvm
        hadoop_conf = sc._jsc.hadoopConfiguration()
        uri = jvm.java.net.URI(hdfs_uri)
        fs = jvm.org.apache.hadoop.fs.FileSystem.get(uri, hadoop_conf)
        path = jvm.org.apache.hadoop.fs.Path(hdfs_uri)
        if not fs.exists(path):
            return False
        statuses = fs.listStatus(path)
        return statuses is not None and len(statuses) > 0
    except Exception:
        return False


def resolve_default_paths(
    sc: SparkContext,
    input_path: str | None,
    output_path: str | None,
) -> tuple[str, str | None]:
    """Resolve sensible default input/output paths when invoked with zero CLI flags."""
    if input_path:
        return input_path, output_path

    if hdfs_path_exists_and_nonempty(sc, DEFAULT_HDFS_CLEAN_INPUT):
        resolved_out = output_path if output_path is not None else DEFAULT_HDFS_PER_DOC_OUTPUT
        return DEFAULT_HDFS_CLEAN_INPUT, resolved_out

    repo_mock = Path(__file__).resolve().parents[1] / DEFAULT_LOCAL_MOCK_INPUT
    fallback_in = str(repo_mock) if repo_mock.exists() else DEFAULT_LOCAL_MOCK_INPUT
    logger.info(
        "HDFS path %s not populated yet; falling back to local mock dataset: %s",
        DEFAULT_HDFS_CLEAN_INPUT,
        fallback_in,
    )
    return fallback_in, output_path


def recommend_num_partitions(
    default_parallelism: int,
    requested_partitions: int | None = None,
    cores_multiplier: int = 2,
) -> int:
    """Tune RDD partition count to `2x` total Spark Worker CPU cores unless overridden."""
    if requested_partitions is not None:
        if requested_partitions <= 0:
            raise ValueError(f"requested_partitions must be >= 1, got {requested_partitions}")
        return int(requested_partitions)
    detected_cores = max(int(default_parallelism), 1)
    factor = max(int(cores_multiplier), 1)
    return max(detected_cores * factor, 2)


def compute_tfidf_dag(
    sc: SparkContext,
    dedup_docs_rdd: RDD[tuple[str, list[str]]],
    num_docs: int,
    num_partitions: int,
    total_corpus_terms: int | None = None,
) -> tuple[RDD[TFIDFRecord], RDD[tuple[str, tuple[str, int]]], object]:
    """Construct the cached, co-partitioned Spark Merged-TF × IDF RDD DAG.

    Returns `(tfidf_rdd, cached_doc_postings_rdd, corpus_bcast)` so the caller
    can cleanly `.unpersist()` cached state after terminal Spark actions finish.
    """
    if total_corpus_terms is None:
        _n, resolved_total_terms = compute_corpus_stats(dedup_docs_rdd)
    else:
        resolved_total_terms = int(total_corpus_terms)

    # Broadcast (N, L_total) once to every Executor JVM/Python worker
    corpus_bcast = sc.broadcast((int(num_docs), int(resolved_total_terms)))
    bcast_ref = corpus_bcast

    # Branch 1: Merged-Document TF(t) = sum_d count(t, d) / L_total (from tf_stage.py)
    merged_tf_rdd = (
        compute_tf_rdd(
            dedup_docs_rdd,
            total_corpus_terms=resolved_total_terms,
            num_partitions=num_partitions,
        )
        .map(to_term_keyed_merged_tf)
        .partitionBy(num_partitions)
    )

    # Branch 2: Co-partitioned per-document postings `(term, (doc_id, count_in_doc))` cached in RAM
    doc_postings_rdd = (
        dedup_docs_rdd.flatMap(emit_doc_term_postings)
        .partitionBy(num_partitions)
        .cache()
    )

    # Count DF(t) across distinct documents without re-shuffling (`mapValues` preserves partitioner)
    df_rdd = doc_postings_rdd.mapValues(lambda _posting: 1).reduceByKey(
        operator.add,
        numPartitions=num_partitions,
    )

    # Co-partitioned Narrow Join 1: Combine Merged TF(t) with DF(t) & compute IDF(t), Merged TF-IDF(t)
    term_stats_rdd = merged_tf_rdd.join(df_rdd, numPartitions=num_partitions).mapValues(
        lambda stats: build_term_stats_value(stats, bcast_ref.value[0])
    )

    # Co-partitioned Narrow Join 2: Attach term-level Merged TF-IDF to cached document postings in RAM
    tfidf_rdd = doc_postings_rdd.join(term_stats_rdd, numPartitions=num_partitions).map(
        build_tfidf_record
    )

    return tfidf_rdd, doc_postings_rdd, corpus_bcast


def run_spark_tfidf_pipeline(
    input_path: str | None = None,
    output_path: str | None = None,
    master: str | None = None,
    num_partitions: int | None = None,
    overwrite: bool = False,
    top_k: int = 15,
    keep_ui_sec: int = 0,
) -> dict[str, int | float]:
    """Execute the full PySpark Stage 3A Merged-TF × IDF pipeline."""
    start_time = time.perf_counter()
    spark = create_spark_session(app_name="WikiTFIDF-CorePipeline", master=master)
    sc = spark.sparkContext
    sc.setLogLevel("WARN")

    dedup_docs_rdd = None
    doc_postings_rdd = None
    tfidf_rdd = None
    corpus_bcast = None

    try:
        resolved_input, resolved_output = resolve_default_paths(
            sc, input_path=input_path, output_path=output_path
        )
        detected_cores = int(sc.defaultParallelism)
        target_partitions = recommend_num_partitions(
            default_parallelism=detected_cores,
            requested_partitions=num_partitions,
        )
        ui_url = getattr(sc, "uiWebUrl", None) or "http://localhost:4040"

        logger.info(
            "Starting Spark Merged-TFIDF Pipeline | input=%s | output=%s | "
            "worker_cores=%d | partitions=%d | dag_ui=%s",
            resolved_input,
            resolved_output or "(none)",
            detected_cores,
            target_partitions,
            ui_url,
        )

        dedup_docs_rdd = load_deduplicated_docs_rdd(
            sc,
            input_path=resolved_input,
            num_partitions=target_partitions,
        ).cache()

        num_docs, total_corpus_terms = compute_corpus_stats(dedup_docs_rdd)
        if num_docs == 0 or total_corpus_terms == 0:
            logger.warning("Corpus at %s contains 0 valid non-empty documents.", resolved_input)
            if resolved_output:
                if overwrite:
                    delete_output_path_if_exists(sc, resolved_output)
                sc.emptyRDD().saveAsTextFile(resolved_output)
            elapsed = time.perf_counter() - start_time
            return {
                "num_docs": 0,
                "total_corpus_terms": 0,
                "vocab_size": 0,
                "tfidf_records": 0,
                "elapsed_sec": float(elapsed),
            }

        tfidf_rdd, doc_postings_rdd, corpus_bcast = compute_tfidf_dag(
            sc=sc,
            dedup_docs_rdd=dedup_docs_rdd,
            num_docs=num_docs,
            num_partitions=target_partitions,
            total_corpus_terms=total_corpus_terms,
        )
        tfidf_rdd = tfidf_rdd.cache()

        total_records = int(tfidf_rdd.count())
        vocab_size = int(doc_postings_rdd.keys().distinct().count())

        logger.info(
            "Merged-TFIDF DAG Summary | Docs (N): %d | Merged Corpus Tokens (L): %d | "
            "Distinct Terms (|V|): %d | Stage 3A Postings: %d",
            num_docs,
            total_corpus_terms,
            vocab_size,
            total_records,
        )

        if top_k > 0 and total_records > 0:
            # Extract distinct term-level scores `(term, global_count, merged_tf, df, idf, merged_tfidf)`
            unique_term_scores = (
                tfidf_rdd.map(lambda r: (r[0], (r[3], r[5], r[6], r[7], r[8])))
                .reduceByKey(lambda a, _b: a, numPartitions=target_partitions)
                .takeOrdered(top_k, key=lambda item: (-item[1][4], item[0]))
            )
            logger.info("Top %d terms ranked by Merged TF-IDF = Merged_TF * IDF:", len(unique_term_scores))
            for rank, (term, (g_cnt, m_tf, df_val, idf_val, m_tfidf)) in enumerate(
                unique_term_scores, start=1
            ):
                logger.info(
                    "  #%02d | term=%-18s | count=%5d | df=%4d | tf=%.6f | idf=%.6f | merged_tfidf=%.6f",
                    rank,
                    term,
                    g_cnt,
                    df_val,
                    m_tf,
                    idf_val,
                    m_tfidf,
                )

        if resolved_output:
            if overwrite:
                delete_output_path_if_exists(sc, resolved_output)
            tfidf_rdd.map(format_tfidf_json_line).saveAsTextFile(resolved_output)
            logger.info("Saved Stage 3A Merged-TFIDF Postings JSONL to: %s", resolved_output)

        elapsed = time.perf_counter() - start_time
        logger.info("Completed Spark Merged-TFIDF Pipeline in %.2fs", elapsed)
        if keep_ui_sec > 0:
            logger.info(
                "Keeping Spark DAG Web UI alive at %s for %ds (--keep-ui-sec)...",
                ui_url,
                keep_ui_sec,
            )
            time.sleep(keep_ui_sec)
        return {
            "num_docs": num_docs,
            "total_corpus_terms": total_corpus_terms,
            "vocab_size": vocab_size,
            "tfidf_records": total_records,
            "num_partitions": target_partitions,
            "elapsed_sec": float(elapsed),
        }
    finally:
        if tfidf_rdd is not None:
            tfidf_rdd.unpersist()
        if doc_postings_rdd is not None:
            doc_postings_rdd.unpersist()
        if dedup_docs_rdd is not None:
            dedup_docs_rdd.unpersist()
        if corpus_bcast is not None:
            corpus_bcast.unpersist()
        spark.stop()


# ============================================================================
# 3. Deterministic Co-Partitioned DAG Simulator (Fast host testing without JVM)
# ============================================================================


def simulate_tfidf_pipeline_in_memory(
    raw_lines: Iterable[str],
    num_simulated_partitions: int = 3,
) -> tuple[int, list[TFIDFRecord]]:
    """Execute the exact same pure worker functions across hash-partitioned buckets.

    Returns `(num_docs, sorted_tfidf_records)`.
    """
    lines_list = list(raw_lines)
    p_count = max(1, num_simulated_partitions)

    # Deduplicate documents by doc_id preserving first occurrence
    global_docs: dict[str, list[str]] = {}
    for i in range(p_count):
        local_docs: dict[str, list[str]] = {}
        for line in lines_list[i::p_count]:
            for doc_id, tokens in parse_clean_doc_line(line):
                if doc_id in local_docs:
                    local_docs[doc_id] = keep_first_doc(local_docs[doc_id], tokens)
                else:
                    local_docs[doc_id] = tokens
        for doc_id, tokens in local_docs.items():
            if doc_id in global_docs:
                global_docs[doc_id] = keep_first_doc(global_docs[doc_id], tokens)
            else:
                global_docs[doc_id] = tokens

    if not global_docs:
        return 0, []

    num_docs = len(global_docs)
    total_corpus_terms = sum(len(tokens) for tokens in global_docs.values())
    if total_corpus_terms <= 0:
        return 0, []

    # Co-partition `(term, (doc_id, doc_count))` by `hash(term) % P`
    term_buckets: list[list[tuple[str, tuple[str, int]]]] = [[] for _ in range(p_count)]
    for doc_pair in global_docs.items():
        for term, posting in emit_doc_term_postings(doc_pair):
            bucket = sum(term.encode("utf-8")) % p_count
            term_buckets[bucket].append((term, posting))

    # Inside each co-partitioned bucket: sum global_count(t), count DF(t), compute Merged_TF * IDF, and join locally
    tfidf_records: list[TFIDFRecord] = []
    for bucket_items in term_buckets:
        global_counts: dict[str, int] = defaultdict(int)
        df_counts: dict[str, int] = defaultdict(int)
        for term, (_doc_id, doc_cnt) in bucket_items:
            global_counts[term] += doc_cnt
            df_counts[term] += 1

        term_stats: dict[str, tuple[int, int, float, int, float, float]] = {}
        for term, g_cnt in global_counts.items():
            merged_tf = float(g_cnt) / float(total_corpus_terms)
            term_stats[term] = build_term_stats_value(
                ((g_cnt, total_corpus_terms, merged_tf), df_counts[term]),
                num_docs,
            )

        for term, posting in bucket_items:
            tfidf_records.append(build_tfidf_record((term, (posting, term_stats[term]))))

    # Sort deterministically by (-merged_tfidf, term, -doc_count, doc_id)
    tfidf_records.sort(key=lambda rec: (-rec[8], rec[0], -rec[2], rec[1]))
    return num_docs, tfidf_records


def run_self_test() -> None:
    """Verify T15 Pooled/Merged TF-IDF on N=2 Toy Corpus and mock_clean_10.jsonl."""
    toy_lines = [
        '{"doc_id": "DocA", "url": "https://en.wikipedia.org/wiki/DocA", "total_terms": 4, "tokens": ["spark", "mapreduce", "spark", "hdfs"]}',
        '{"doc_id": "DocB", "url": "https://en.wikipedia.org/wiki/DocB", "total_terms": 3, "tokens": ["mapreduce", "hdfs", "hadoop"]}',
        '{"doc_id": "DocA", "url": "https://en.wikipedia.org/wiki/DocA", "total_terms": 1, "tokens": ["duplicate_ignored"]}',
    ]

    # Merged corpus length L_total = 4 + 3 = 7, N = 2:
    # spark:     count=2, TF=2/7, DF=1, IDF=ln(2), Merged_TFIDF = (2/7)*ln(2)
    # hadoop:    count=1, TF=1/7, DF=1, IDF=ln(2), Merged_TFIDF = (1/7)*ln(2)
    # mapreduce: count=2, TF=2/7, DF=2, IDF=0.0,   Merged_TFIDF = 0.0
    # hdfs:      count=2, TF=2/7, DF=2, IDF=0.0,   Merged_TFIDF = 0.0
    num_docs, records = simulate_tfidf_pipeline_in_memory(toy_lines, num_simulated_partitions=3)
    assert num_docs == 2, f"Expected N=2, got {num_docs}"
    assert len(records) == 6, f"Expected 6 Stage 3A posting records, got {len(records)}"

    by_key = {(rec[0], rec[1]): rec for rec in records}
    ln2 = math.log(2.0)

    expected_toy = {
        ("spark", "DocA"): (2.0 / 7.0, ln2, (2.0 / 7.0) * ln2),
        ("hadoop", "DocB"): (1.0 / 7.0, ln2, (1.0 / 7.0) * ln2),
        ("mapreduce", "DocA"): (2.0 / 7.0, 0.0, 0.0),
        ("mapreduce", "DocB"): (2.0 / 7.0, 0.0, 0.0),
        ("hdfs", "DocA"): (2.0 / 7.0, 0.0, 0.0),
        ("hdfs", "DocB"): (2.0 / 7.0, 0.0, 0.0),
    }
    for key, (exp_tf, exp_idf, exp_tfidf) in expected_toy.items():
        actual = by_key[key]
        assert abs(actual[5] - exp_tf) < 1e-15, f"Merged TF mismatch on {key}"
        assert abs(actual[7] - exp_idf) < 1e-15, f"IDF mismatch on {key}"
        assert abs(actual[8] - exp_tfidf) < 1e-15, f"Merged TF-IDF mismatch on {key}"

    logger.info("Toy Corpus (N=2, L=7) Pooled/Merged TF-IDF check: PASSED")

    mock_path = Path(__file__).resolve().parents[1] / DEFAULT_LOCAL_MOCK_INPUT
    if mock_path.exists():
        raw_lines = mock_path.read_text(encoding="utf-8").splitlines()
        n_mock, mock_records = simulate_tfidf_pipeline_in_memory(
            raw_lines, num_simulated_partitions=4
        )
        assert n_mock == 10, f"Expected N=10, got {n_mock}"
        assert len(mock_records) == 23477, f"Expected 23477 Stage 3A postings, got {len(mock_records)}"
        by_term: dict[str, TFIDFRecord] = {}
        for rec in mock_records:
            if rec[0] not in by_term:
                by_term[rec[0]] = rec
        top_terms = sorted(by_term.values(), key=lambda r: (-r[8], r[0]))
        logger.info(
            "mock_clean_10.jsonl Stage 3A Merged-TFIDF check: PASSED | N=%d | |V|=%d | Postings=%d",
            n_mock,
            len(by_term),
            len(mock_records),
        )
        for rank, rec in enumerate(top_terms[:10], start=1):
            logger.info(
                "  #%02d | term=%-18s | count=%5d | df=%2d | tf=%.6f | idf=%.6f | merged_tfidf=%.6f",
                rank,
                rec[0],
                rec[3],
                rec[6],
                rec[5],
                rec[7],
                rec[8],
            )


# ============================================================================
# 4. CLI Entrypoint (`spark-submit` & `python -m spark_jobs.tfidf_pipeline`)
# ============================================================================


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Task T15: Compute Merged-Corpus TF(t) * Corpus IDF(t) on Apache Spark."
    )
    parser.add_argument(
        "--input",
        type=str,
        default=None,
        help=(
            "Input Stage 2 CleanDocument JSONL path "
            f"(defaults to {DEFAULT_HDFS_CLEAN_INPUT} if populated, else {DEFAULT_LOCAL_MOCK_INPUT})."
        ),
    )
    parser.add_argument(
        "--output",
        type=str,
        default=None,
        help=f"Output Stage 3A path (e.g. {DEFAULT_HDFS_PER_DOC_OUTPUT}).",
    )
    parser.add_argument(
        "--master",
        type=str,
        default=None,
        help="Optional Spark master URI override (e.g. 'local[*]' or 'spark://master-node:7077').",
    )
    parser.add_argument(
        "--partitions",
        type=int,
        default=None,
        help="Number of RDD hash partitions across Spark Workers (defaults to 2x worker cores).",
    )
    parser.add_argument(
        "--keep-ui-sec",
        type=int,
        default=0,
        help="Seconds to keep Spark DAG UI (:4040) alive after job completion for inspection.",
    )
    parser.add_argument(
        "--top",
        type=int,
        default=15,
        help="Log top-K terms ranked by Merged TF-IDF (0 to disable).",
    )
    parser.add_argument(
        "--overwrite",
        action="store_true",
        help="Overwrite output directory/file if it already exists.",
    )
    parser.add_argument(
        "--engine",
        choices=("auto", "spark", "local"),
        default="auto",
        help="Execution engine: 'spark' (requires PySpark), 'local' (pure Python simulator), or 'auto'.",
    )
    parser.add_argument(
        "--self-test",
        action="store_true",
        help="Run built-in Pooled/Merged TF-IDF verification suite.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)

    if args.self_test:
        run_self_test()
        return 0

    has_pyspark = False
    try:
        import pyspark  # noqa: F401

        has_pyspark = True
    except ImportError:
        has_pyspark = False

    if args.engine == "spark" and not has_pyspark:
        logger.error(
            "PySpark is not installed in this Python environment. "
            "Run on the Spark Master node via:\n"
            "  /opt/spark/bin/spark-submit --master spark://master-node:7077 "
            "spark_jobs/tfidf_pipeline.py --input hdfs://master-node:9000/data/clean "
            "--output hdfs://master-node:9000/output/per_doc_tfidf --overwrite"
        )
        return 1

    if args.engine == "spark" or (args.engine == "auto" and has_pyspark):
        run_spark_tfidf_pipeline(
            input_path=args.input,
            output_path=args.output,
            master=args.master,
            num_partitions=args.partitions,
            overwrite=args.overwrite,
            top_k=args.top,
            keep_ui_sec=args.keep_ui_sec,
        )
        return 0

    resolved_local_in = Path(args.input or DEFAULT_LOCAL_MOCK_INPUT)
    tuned_local_partitions = recommend_num_partitions(
        default_parallelism=2,
        requested_partitions=args.partitions,
    )
    logger.info(
        "PySpark not found in host Python; running pure-Python Co-Partitioned Merged-TFIDF simulator on %s (partitions=%d)",
        resolved_local_in,
        tuned_local_partitions,
    )
    raw_lines = resolved_local_in.read_text(encoding="utf-8").splitlines()
    num_docs, records = simulate_tfidf_pipeline_in_memory(
        raw_lines,
        num_simulated_partitions=tuned_local_partitions,
    )
    by_term: dict[str, TFIDFRecord] = {}
    for rec in records:
        if rec[0] not in by_term:
            by_term[rec[0]] = rec
    top_terms = sorted(by_term.values(), key=lambda r: (-r[8], r[0]))

    logger.info(
        "Merged-TFIDF Summary | Unique Docs (N): %d | Distinct Terms (|V|): %d | Stage 3A Postings: %d",
        num_docs,
        len(by_term),
        len(records),
    )

    if args.top > 0 and top_terms:
        logger.info("Top %d terms ranked by Merged TF-IDF:", min(args.top, len(top_terms)))
        for rank, rec in enumerate(top_terms[: args.top], start=1):
            logger.info(
                "  #%02d | term=%-18s | count=%5d | df=%3d | tf=%.6f | idf=%.6f | merged_tfidf=%.6f",
                rank,
                rec[0],
                rec[3],
                rec[6],
                rec[5],
                rec[7],
                rec[8],
            )

    if args.output:
        out_path = Path(args.output)
        if out_path.exists() and not args.overwrite:
            raise FileExistsError(
                f"Output path '{out_path}' already exists. Pass --overwrite to replace it."
            )
        out_path.parent.mkdir(parents=True, exist_ok=True)
        with out_path.open("w", encoding="utf-8", newline="\n") as out_f:
            for rec in records:
                out_f.write(format_tfidf_json_line(rec) + "\n")
        logger.info("Wrote %d Stage 3A Merged-TFIDF JSONL lines to %s", len(records), out_path)

    return 0


if __name__ == "__main__":
    sys.exit(main())
