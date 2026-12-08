"""Stage 3A (Part 2 - Task T15): End-to-End Distributed TF-IDF Pipeline in PySpark.

Builds directly on `spark_jobs.tf_stage` (Task T10) to compute global Document
Frequency DF(t), natural-log Inverse Document Frequency IDF(t), and Per-Document
TF-IDF scores without writing intermediate disk files:

    TF(t, d)     = count(t, d) / total_terms(d)
    IDF(t)       = ln(N / DF(t))                  [Python math.log(N / df)]
    TF-IDF(t, d) = TF(t, d) * IDF(t)

Key Distributed Optimizations (matching Sequence Diagram 06_sequence_spark_dag.puml):
1. Map-side Combiner (`reduceByKey`) collapses repeated tokens inside Executor RAM.
2. Broadcast Variable (`sc.broadcast(N)`) ships corpus size `N` once per Worker node.
3. Co-partitioned In-Memory Caching (`.partitionBy(P).cache()`): partitions `(term, (doc_id, tf))`
   by `term` once in RAM so both the `DF(t)` aggregation (`mapValues -> reduceByKey`) and
   the `(TF, IDF)` `.join()` preserve partitioning without re-shuffling the TF table.
4. Full IEEE-754 `float64` JSONL output to `hdfs://namenode:9000/output/per_doc_tfidf/`
   retaining ubiquitous terms (`DF(t) == N -> IDF = 0.0`) for 100% key-set consistency.
"""

from __future__ import annotations

import argparse
import json
import logging
import math
import operator
import sys
import time
from collections import defaultdict
from pathlib import Path
from typing import TYPE_CHECKING, Iterable, Tuple

_REPO_ROOT = str(Path(__file__).resolve().parents[1])
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)

from spark_jobs.tf_stage import (
    TFRecord,
    create_spark_session,
    delete_output_path_if_exists,
    load_deduplicated_docs_rdd,
    compute_tf_rdd,
    simulate_tf_pipeline_in_memory,
)

if TYPE_CHECKING:
    from pyspark import RDD, SparkContext

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("tfidf_pipeline")

DEFAULT_HDFS_CLEAN_INPUT = "hdfs://namenode:9000/data/clean"
DEFAULT_HDFS_PER_DOC_OUTPUT = "hdfs://namenode:9000/output/per_doc_tfidf"
DEFAULT_LOCAL_MOCK_INPUT = "data/mock/mock_clean_10.jsonl"

# Flat tuple layout: (term, doc_id, tf, idf, tfidf)
TFIDFRecord = Tuple[str, str, float, float, float]


# ============================================================================
# 1. Pure Worker Functions (Top-level, stateless, safe for PySpark cloudpickle)
# ============================================================================


def to_term_keyed_tf(record: TFRecord) -> tuple[str, tuple[str, float]]:
    """Re-key a `TFRecord` `(term, doc_id, count, total_terms, tf)` into `(term, (doc_id, tf))`."""
    term, doc_id, _count, _total_terms, tf_score = record
    return (term, (doc_id, tf_score))


def compute_idf_from_df(num_docs: int, doc_freq: int) -> float:
    """Compute unified natural-logarithm `IDF(t) = ln(N / DF(t))` in IEEE-754 float64.

    When `doc_freq == num_docs`, `math.log(1.0)` returns `0.0` exactly.
    """
    if num_docs <= 0 or doc_freq <= 0:
        raise ValueError(f"Invalid corpus counts: N={num_docs}, df={doc_freq}")
    return math.log(float(num_docs) / float(doc_freq))


def build_tfidf_record(
    joined_item: tuple[str, tuple[tuple[str, float], float]],
) -> TFIDFRecord:
    """Combine joined `(term, ((doc_id, tf), idf))` into `(term, doc_id, tf, idf, tfidf)`."""
    term, ((doc_id, tf_score), idf_score) = joined_item
    tfidf_score = float(tf_score) * float(idf_score)
    return (term, doc_id, float(tf_score), float(idf_score), tfidf_score)


def format_tfidf_json_line(record: TFIDFRecord) -> str:
    """Serialize a `TFIDFRecord` into Stage 3A `TermDocTFIDF` JSONL (full float64 precision)."""
    term, doc_id, tf_score, idf_score, tfidf_score = record
    payload = {
        "term": term,
        "doc_id": doc_id,
        "tf": tf_score,
        "idf": idf_score,
        "tfidf": tfidf_score,
    }
    return json.dumps(payload, ensure_ascii=False)


# ============================================================================
# 2. Distributed PySpark RDD DAG (Broadcast + Cache + Co-Partitioned Join)
# ============================================================================


def hdfs_path_exists_and_nonempty(sc: SparkContext, hdfs_uri: str) -> bool:
    """Return True if `hdfs_uri` exists on HDFS and contains at least one non-hidden file."""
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
    """Tune RDD partition count to `2x` total Spark Worker CPU cores unless overridden.

    Matches the cluster scaling rule `partitions = 2 * total_worker_cores` to overlap
    HDFS/Shuffle I/O with CPU execution and mitigate stragglers without scheduler bloat.
    """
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
) -> tuple[RDD[TFIDFRecord], RDD[tuple[str, tuple[str, float]]], object]:
    """Construct the cached, co-partitioned Spark TF-IDF RDD DAG.

    Returns `(tfidf_rdd, cached_term_tf_rdd, n_broadcast)` so the caller can
    cleanly `.unpersist()` cached state after terminal Spark actions finish.
    """
    # Broadcast total document count N once to each Executor JVM/Python worker
    n_broadcast = sc.broadcast(int(num_docs))
    bcast_ref = n_broadcast

    # Stage 1: Map-side Combiner for TF(t, d), then partition by `term` and cache in RAM.
    # Because `compute_tf_rdd` already reduced by `(term, doc_id)`, every `(term, doc_id)`
    # pair in `term_tf_rdd` is guaranteed distinct.
    tf_rdd = compute_tf_rdd(dedup_docs_rdd, num_partitions=num_partitions)
    term_tf_rdd = (
        tf_rdd.map(to_term_keyed_tf)
        .partitionBy(num_partitions)
        .cache()
    )

    # Stage 2: Shuffle/Partition-aligned DF(t) & IDF(t) calculation.
    # `mapValues` preserves `PortableHashPartitioner(num_partitions)`, allowing Spark
    # to aggregate `DF(t)` per partition and keep the exact same partitioner on `idf_rdd`.
    df_rdd = term_tf_rdd.mapValues(lambda _doc_tf: 1).reduceByKey(
        operator.add,
        numPartitions=num_partitions,
    )
    idf_rdd = df_rdd.mapValues(
        lambda df: compute_idf_from_df(bcast_ref.value, df)
    )

    # Stage 3: Co-partitioned Narrow Join of `term_tf_rdd` (cached) and `idf_rdd`
    tfidf_rdd = term_tf_rdd.join(idf_rdd, numPartitions=num_partitions).map(
        build_tfidf_record
    )

    return tfidf_rdd, term_tf_rdd, n_broadcast


def run_spark_tfidf_pipeline(
    input_path: str | None = None,
    output_path: str | None = None,
    master: str | None = None,
    num_partitions: int | None = None,
    overwrite: bool = False,
    top_k: int = 15,
    keep_ui_sec: int = 0,
) -> dict[str, int | float]:
    """Execute the full PySpark Stage 3A Per-Document TF-IDF pipeline."""
    start_time = time.perf_counter()
    spark = create_spark_session(app_name="WikiTFIDF-CorePipeline", master=master)
    sc = spark.sparkContext
    sc.setLogLevel("WARN")

    dedup_docs_rdd = None
    term_tf_rdd = None
    tfidf_rdd = None
    n_broadcast = None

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
            "Starting Spark TF-IDF Pipeline | input=%s | output=%s | "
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

        num_docs = int(dedup_docs_rdd.count())
        if num_docs == 0:
            logger.warning("Corpus at %s contains 0 valid non-empty documents.", resolved_input)
            if resolved_output:
                if overwrite:
                    delete_output_path_if_exists(sc, resolved_output)
                sc.emptyRDD().saveAsTextFile(resolved_output)
            elapsed = time.perf_counter() - start_time
            return {
                "num_docs": 0,
                "vocab_size": 0,
                "tfidf_records": 0,
                "elapsed_sec": float(elapsed),
            }

        tfidf_rdd, term_tf_rdd, n_broadcast = compute_tfidf_dag(
            sc=sc,
            dedup_docs_rdd=dedup_docs_rdd,
            num_docs=num_docs,
            num_partitions=target_partitions,
        )
        tfidf_rdd = tfidf_rdd.cache()

        total_records = int(tfidf_rdd.count())
        vocab_size = int(term_tf_rdd.keys().distinct().count())

        logger.info(
            "TF-IDF DAG Summary | Unique Docs (N): %d | Distinct Terms (|V|): %d | "
            "Stage 3A (term, doc_id) Records: %d",
            num_docs,
            vocab_size,
            total_records,
        )

        if top_k > 0 and total_records > 0:
            top_records = tfidf_rdd.takeOrdered(
                top_k,
                key=lambda rec: (-rec[4], rec[0], rec[1]),
            )
            logger.info("Top %d (term, doc_id) entries ranked by TF-IDF:", len(top_records))
            for rank, (term, doc_id, tf_val, idf_val, tfidf_val) in enumerate(
                top_records, start=1
            ):
                logger.info(
                    "  #%02d | doc=%-26s | term=%-16s | tf=%.6f | idf=%.6f | tfidf=%.6f",
                    rank,
                    doc_id,
                    term,
                    tf_val,
                    idf_val,
                    tfidf_val,
                )

        if resolved_output:
            if overwrite:
                delete_output_path_if_exists(sc, resolved_output)
            tfidf_rdd.map(format_tfidf_json_line).saveAsTextFile(resolved_output)
            logger.info("Saved Stage 3A TermDocTFIDF JSONL to: %s", resolved_output)

        elapsed = time.perf_counter() - start_time
        logger.info("Completed Spark TF-IDF Pipeline in %.2fs", elapsed)
        if keep_ui_sec > 0:
            logger.info(
                "Keeping Spark DAG Web UI alive at %s for %ds (--keep-ui-sec)...",
                ui_url,
                keep_ui_sec,
            )
            time.sleep(keep_ui_sec)
        return {
            "num_docs": num_docs,
            "vocab_size": vocab_size,
            "tfidf_records": total_records,
            "num_partitions": target_partitions,
            "elapsed_sec": float(elapsed),
        }
    finally:
        if tfidf_rdd is not None:
            tfidf_rdd.unpersist()
        if term_tf_rdd is not None:
            term_tf_rdd.unpersist()
        if dedup_docs_rdd is not None:
            dedup_docs_rdd.unpersist()
        if n_broadcast is not None:
            n_broadcast.unpersist()
        spark.stop()


# ============================================================================
# 3. Deterministic Co-Partitioned DAG Simulator (Fast host testing without JVM)
# ============================================================================


def simulate_tfidf_pipeline_in_memory(
    raw_lines: Iterable[str],
    num_simulated_partitions: int = 3,
) -> tuple[int, list[TFIDFRecord]]:
    """Execute the exact same pure worker functions (`to_term_keyed_tf`,
    `compute_idf_from_df`, `build_tfidf_record`) across hash-partitioned buckets.

    Returns `(num_docs, sorted_tfidf_records)`.
    """
    tf_records = simulate_tf_pipeline_in_memory(
        raw_lines,
        num_simulated_partitions=num_simulated_partitions,
    )
    if not tf_records:
        return 0, []

    unique_docs = {rec[1] for rec in tf_records}
    num_docs = len(unique_docs)
    p_count = max(1, num_simulated_partitions)

    # Co-partition `(term, (doc_id, tf))` by `hash(term) % P`
    term_tf_partitions: list[list[tuple[str, tuple[str, float]]]] = [
        [] for _ in range(p_count)
    ]
    for rec in tf_records:
        term, doc_tf = to_term_keyed_tf(rec)
        bucket = sum( term.encode("utf-8") ) % p_count
        term_tf_partitions[bucket].append((term, doc_tf))

    # Compute DF(t) & IDF(t) inside each co-partitioned bucket, then join locally
    tfidf_records: list[TFIDFRecord] = []
    for bucket_items in term_tf_partitions:
        df_counts: dict[str, int] = defaultdict(int)
        for term, _doc_tf in bucket_items:
            df_counts[term] += 1

        idf_table: dict[str, float] = {
            term: compute_idf_from_df(num_docs, df_val)
            for term, df_val in df_counts.items()
        }

        for term, doc_tf in bucket_items:
            joined_item = (term, (doc_tf, idf_table[term]))
            tfidf_records.append(build_tfidf_record(joined_item))

    tfidf_records.sort(key=lambda rec: (-rec[4], rec[0], rec[1]))
    return num_docs, tfidf_records


def run_self_test() -> None:
    """Verify T15 against Section 5 (N=2 Toy Walkthrough) of docs/data_contract.md
    and all 10 Wikipedia articles in data/mock/mock_clean_10.jsonl.
    """
    toy_lines = [
        '{"doc_id": "DocA", "url": "https://en.wikipedia.org/wiki/DocA", "total_terms": 4, "tokens": ["spark", "mapreduce", "spark", "hdfs"]}',
        '{"doc_id": "DocB", "url": "https://en.wikipedia.org/wiki/DocB", "total_terms": 3, "tokens": ["mapreduce", "hdfs", "hadoop"]}',
        '{"doc_id": "DocA", "url": "https://en.wikipedia.org/wiki/DocA", "total_terms": 1, "tokens": ["duplicate_ignored"]}',
    ]

    num_docs, records = simulate_tfidf_pipeline_in_memory(toy_lines, num_simulated_partitions=3)
    assert num_docs == 2, f"Expected N=2, got {num_docs}"
    assert len(records) == 6, f"Expected 6 Stage 3A records (including IDF=0 terms), got {len(records)}"

    by_key = {(rec[0], rec[1]): rec for rec in records}
    ln2 = math.log(2.0)

    # Exact assertions matching Section 5 table in docs/data_contract.md
    expected_toy = {
        ("spark", "DocA"): (0.5, ln2, 0.5 * ln2),
        ("hadoop", "DocB"): (1.0 / 3.0, ln2, (1.0 / 3.0) * ln2),
        ("mapreduce", "DocA"): (0.25, 0.0, 0.0),
        ("mapreduce", "DocB"): (1.0 / 3.0, 0.0, 0.0),
        ("hdfs", "DocA"): (0.25, 0.0, 0.0),
        ("hdfs", "DocB"): (1.0 / 3.0, 0.0, 0.0),
    }
    for key, (exp_tf, exp_idf, exp_tfidf) in expected_toy.items():
        actual = by_key[key]
        assert abs(actual[2] - exp_tf) < 1e-15, f"TF mismatch on {key}"
        assert abs(actual[3] - exp_idf) < 1e-15, f"IDF mismatch on {key}"
        assert abs(actual[4] - exp_tfidf) < 1e-15, f"TF-IDF mismatch on {key}"

    logger.info("Toy Corpus (N=2) Stage 3A Data Contract check: PASSED")

    mock_path = Path(__file__).resolve().parents[1] / DEFAULT_LOCAL_MOCK_INPUT
    if mock_path.exists():
        raw_lines = mock_path.read_text(encoding="utf-8").splitlines()
        n_mock, mock_records = simulate_tfidf_pipeline_in_memory(
            raw_lines, num_simulated_partitions=4
        )
        assert n_mock == 10, f"Expected N=10, got {n_mock}"
        assert len(mock_records) == 23477, f"Expected 23477 Stage 3A records, got {len(mock_records)}"
        vocab = {rec[0] for rec in mock_records}
        logger.info(
            "mock_clean_10.jsonl Stage 3A check: PASSED | N=%d | |V|=%d | Records=%d",
            n_mock,
            len(vocab),
            len(mock_records),
        )
        for rank, (term, doc_id, tf_val, idf_val, tfidf_val) in enumerate(
            mock_records[:10], start=1
        ):
            logger.info(
                "  #%02d | doc=%-28s | term=%-16s | tf=%.6f | idf=%.6f | tfidf=%.6f",
                rank,
                doc_id,
                term,
                tf_val,
                idf_val,
                tfidf_val,
            )


# ============================================================================
# 4. CLI Entrypoint (`spark-submit` & `python -m spark_jobs.tfidf_pipeline`)
# ============================================================================


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Task T15: Compute Stage 3A Per-Document TF-IDF on Apache Spark."
    )
    parser.add_argument(
        "--input",
        type=str,
        default=None,
        help=(
            "Input Stage 2 CleanDocument JSONL path "
            "(defaults to hdfs://namenode:9000/data/clean if populated, else data/mock/mock_clean_10.jsonl)."
        ),
    )
    parser.add_argument(
        "--output",
        type=str,
        default=None,
        help="Output Stage 3A TermDocTFIDF path (e.g. hdfs://namenode:9000/output/per_doc_tfidf).",
    )
    parser.add_argument(
        "--master",
        type=str,
        default=None,
        help="Optional Spark master URI override (e.g. 'local[*]' or 'spark://spark-master:7077').",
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
        help="Log top-K (term, doc_id) records ranked by TF-IDF (0 to disable).",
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
        help="Run built-in Stage 3A Data Contract & mock_clean_10.jsonl verification suite.",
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
            "Run inside the Spark Docker container via:\n"
            "  docker exec spark-master /opt/spark/bin/spark-submit "
            "--master spark://spark-master:7077 /workspace/spark_jobs/tfidf_pipeline.py "
            "--input /workspace/data/mock/mock_clean_10.jsonl "
            "--output hdfs://namenode:9000/output/per_doc_tfidf --overwrite"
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

    # Fallback: pure-Python co-partitioned simulator on host OS without PySpark
    resolved_local_in = Path(args.input or DEFAULT_LOCAL_MOCK_INPUT)
    tuned_local_partitions = recommend_num_partitions(
        default_parallelism=3,
        requested_partitions=args.partitions,
    )
    logger.info(
        "PySpark not found in host Python; running pure-Python Co-Partitioned DAG simulator on %s (partitions=%d)",
        resolved_local_in,
        tuned_local_partitions,
    )
    raw_lines = resolved_local_in.read_text(encoding="utf-8").splitlines()
    num_docs, records = simulate_tfidf_pipeline_in_memory(
        raw_lines,
        num_simulated_partitions=tuned_local_partitions,
    )
    vocab_size = len({rec[0] for rec in records})
    logger.info(
        "TF-IDF Summary | Unique Docs (N): %d | Distinct Terms (|V|): %d | Stage 3A Records: %d",
        num_docs,
        vocab_size,
        len(records),
    )

    if args.top > 0 and records:
        logger.info("Top %d (term, doc_id) entries ranked by TF-IDF:", min(args.top, len(records)))
        for rank, (term, doc_id, tf_val, idf_val, tfidf_val) in enumerate(
            records[: args.top], start=1
        ):
            logger.info(
                "  #%02d | doc=%-28s | term=%-16s | tf=%.6f | idf=%.6f | tfidf=%.6f",
                rank,
                doc_id,
                term,
                tf_val,
                idf_val,
                tfidf_val,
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
        logger.info("Wrote %d Stage 3A TermDocTFIDF JSONL lines to %s", len(records), out_path)

    return 0


if __name__ == "__main__":
    sys.exit(main())
