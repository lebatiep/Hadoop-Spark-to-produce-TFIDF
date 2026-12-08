"""Stage 3A (Part 1 - Task T10): Distributed Term Frequency TF(t, d) in PySpark.

Reads Stage 2 CleanDocument JSONL records from HDFS or local storage:
    {"doc_id": "MapReduce", "url": "...", "total_terms": 2902, "tokens": [...]}

Computes normalized Term Frequency using Spark RDD Map-side Combiners (`reduceByKey`):
    TF(t, d) = count(t, d) / total_terms(d)

Emits TF JSONL records conforming to docs/data_contract.md:
    {"term": "mapreduce", "doc_id": "MapReduce", "count": 120, "total_terms": 2902, "tf": 0.04135079255685734}

Also exposes `load_deduplicated_docs_rdd` and `compute_tf_rdd` for direct in-memory
chaining inside `spark_jobs/tfidf_pipeline.py` (Task T15).
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
import time
from collections import defaultdict
from pathlib import Path
from typing import TYPE_CHECKING, Iterable, Iterator, Tuple

_REPO_ROOT = str(Path(__file__).resolve().parents[1])
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)

if TYPE_CHECKING:
    from pyspark import RDD, SparkContext
    from pyspark.sql import SparkSession

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("tf_stage")

# Tuple layout kept flat to minimize Python <-> JVM serialization overhead:
# (term, doc_id, count_in_doc, total_terms_in_doc, tf_float64)
TFRecord = Tuple[str, str, int, int, float]


# ============================================================================
# 1. Pure Worker Functions (Top-level, stateless, safe for PySpark cloudpickle)
# ============================================================================


def parse_clean_doc_line(raw_line: str) -> list[tuple[str, list[str]]]:
    """Parse one Stage 2 CleanDocument JSONL line into `[(doc_id, tokens)]`.

    Returns an empty list `[]` (filtered out by `flatMap`) if the line is blank,
    malformed, missing `doc_id`, or has zero valid tokens (preventing division by 0).
    """
    if not raw_line:
        return []
    stripped = raw_line.strip()
    if not stripped:
        return []

    try:
        payload = json.loads(stripped)
    except json.JSONDecodeError:
        logger.warning("Skipping malformed JSONL line: %.120s", stripped)
        return []

    if not isinstance(payload, dict):
        return []

    raw_doc_id = payload.get("doc_id")
    raw_tokens = payload.get("tokens")
    if not isinstance(raw_doc_id, str):
        return []

    doc_id = raw_doc_id.strip()
    if not doc_id or not isinstance(raw_tokens, list):
        return []

    tokens = [tok for tok in raw_tokens if isinstance(tok, str) and tok]
    if not tokens:
        return []

    return [(doc_id, tokens)]


def keep_first_doc(tokens_a: list[str], _tokens_b: list[str]) -> list[str]:
    """Associative reducer for `reduceByKey` to deduplicate identical `doc_id` records."""
    return tokens_a


def emit_term_occurrences(
    doc_pair: tuple[str, list[str]],
) -> Iterator[tuple[tuple[str, str], tuple[int, int]]]:
    """Map one deduplicated `(doc_id, tokens)` document to `((term, doc_id), (1, total_terms))`."""
    doc_id, tokens = doc_pair
    total_terms = len(tokens)
    if total_terms <= 0:
        return
    for term in tokens:
        yield ((term, doc_id), (1, total_terms))


def combine_term_counts(
    acc_a: tuple[int, int],
    acc_b: tuple[int, int],
) -> tuple[int, int]:
    """Associative & commutative combiner for `reduceByKey`.

    Spark executes this function first inside each Executor's RAM (Map-side Combiner)
    to sum duplicate `(term, doc_id)` occurrences locally before writing Shuffle blocks,
    and then across partitions on the Reducer side.
    """
    return (acc_a[0] + acc_b[0], acc_a[1])


def build_tf_record(
    combined_item: tuple[tuple[str, str], tuple[int, int]],
) -> TFRecord:
    """Compute IEEE-754 float64 normalized Term Frequency `TF(t, d) = count / total_terms`."""
    (term, doc_id), (count, total_terms) = combined_item
    tf_score = float(count) / float(total_terms)
    return (term, doc_id, count, total_terms, tf_score)


def format_tf_json_line(record: TFRecord) -> str:
    """Serialize a `TFRecord` into a single-line UTF-8 JSON string (full float64 precision)."""
    term, doc_id, count, total_terms, tf_score = record
    payload = {
        "term": term,
        "doc_id": doc_id,
        "count": count,
        "total_terms": total_terms,
        "tf": tf_score,
    }
    return json.dumps(payload, ensure_ascii=False)


# ============================================================================
# 2. Distributed PySpark RDD DAG Transformations (Used by T10 & T15)
# ============================================================================


def create_spark_session(
    app_name: str = "WikiTFIDF-TFStage",
    master: str | None = None,
) -> SparkSession:
    """Create or retrieve a configured PySpark `SparkSession`."""
    from pyspark.sql import SparkSession

    builder = SparkSession.builder.appName(app_name).config(
        "spark.executorEnv.PYTHONPATH", _REPO_ROOT
    )
    if master:
        builder = builder.master(master)
    return builder.getOrCreate()


def delete_output_path_if_exists(sc: SparkContext, output_path: str) -> bool:
    """Delete an existing HDFS or local output directory via JVM Hadoop FileSystem."""
    jvm = sc._jvm
    hadoop_conf = sc._jsc.hadoopConfiguration()
    uri = jvm.java.net.URI(output_path)
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(uri, hadoop_conf)
    path = jvm.org.apache.hadoop.fs.Path(output_path)
    if fs.exists(path):
        logger.info("Overwriting existing output path: %s", output_path)
        return bool(fs.delete(path, True))
    return False


def load_deduplicated_docs_rdd(
    sc: SparkContext,
    input_path: str,
    num_partitions: int | None = None,
) -> RDD[tuple[str, list[str]]]:
    """Read Stage 2 CleanDocument JSONL and deduplicate by `doc_id`.

    Guarantees:
    - Blank lines, malformed JSON, and empty documents (`len(tokens) == 0`) are dropped.
    - Every `doc_id` appears at most once across the distributed RDD.
    """
    raw_lines_rdd = (
        sc.textFile(input_path, minPartitions=num_partitions)
        if num_partitions
        else sc.textFile(input_path)
    )
    parsed_docs_rdd = raw_lines_rdd.flatMap(parse_clean_doc_line)
    if num_partitions:
        return parsed_docs_rdd.reduceByKey(keep_first_doc, numPartitions=num_partitions)
    return parsed_docs_rdd.reduceByKey(keep_first_doc)


def compute_tf_rdd(
    dedup_docs_rdd: RDD[tuple[str, list[str]]],
    num_partitions: int | None = None,
) -> RDD[TFRecord]:
    """Compute `TF(t, d)` across all documents using Spark `reduceByKey` Map-side Combiner.

    Input:
        `dedup_docs_rdd`: RDD of unique `(doc_id, tokens)` pairs.
    Output:
        RDD of `(term, doc_id, count, total_terms, tf)` where each `(term, doc_id)` is unique.
    """
    raw_occurrences_rdd = dedup_docs_rdd.flatMap(emit_term_occurrences)
    if num_partitions:
        combined_counts_rdd = raw_occurrences_rdd.reduceByKey(
            combine_term_counts,
            numPartitions=num_partitions,
        )
    else:
        combined_counts_rdd = raw_occurrences_rdd.reduceByKey(combine_term_counts)
    return combined_counts_rdd.map(build_tf_record)


def run_spark_tf_stage(
    input_path: str,
    output_path: str | None = None,
    master: str | None = None,
    num_partitions: int | None = None,
    overwrite: bool = False,
    top_k: int = 10,
) -> dict[str, int | float]:
    """Execute the standalone PySpark Term Frequency job and optionally write JSONL output."""
    start_time = time.perf_counter()
    spark = create_spark_session(master=master)
    sc = spark.sparkContext
    sc.setLogLevel("WARN")

    try:
        logger.info("Reading Stage 2 CleanDocument JSONL from: %s", input_path)
        dedup_docs_rdd = load_deduplicated_docs_rdd(
            sc,
            input_path=input_path,
            num_partitions=num_partitions,
        ).cache()

        num_docs = dedup_docs_rdd.count()
        total_raw_tokens = dedup_docs_rdd.map(lambda pair: len(pair[1])).sum()

        tf_rdd = compute_tf_rdd(
            dedup_docs_rdd,
            num_partitions=num_partitions,
        ).cache()

        unique_term_doc_pairs = tf_rdd.count()
        combiner_reduction_pct = (
            (1.0 - (unique_term_doc_pairs / total_raw_tokens)) * 100.0
            if total_raw_tokens > 0
            else 0.0
        )

        logger.info(
            "TF Stage Summary | Unique Docs (N): %d | Raw Tokens Mapped: %d | "
            "Combined (term, doc_id) Pairs: %d (%.1f%% Map-side Reduction)",
            num_docs,
            total_raw_tokens,
            unique_term_doc_pairs,
            combiner_reduction_pct,
        )

        if top_k > 0 and unique_term_doc_pairs > 0:
            # Sort descending by TF, tie-break ascending by (term, doc_id)
            top_records = tf_rdd.takeOrdered(
                top_k,
                key=lambda rec: (-rec[4], rec[0], rec[1]),
            )
            logger.info("Top %d (term, doc_id) entries by TF score:", len(top_records))
            for rank, (term, doc_id, count, total_terms, tf_val) in enumerate(
                top_records, start=1
            ):
                logger.info(
                    "  #%02d | doc=%-22s | term=%-16s | count=%4d / %-5d | tf=%.6f",
                    rank,
                    doc_id,
                    term,
                    count,
                    total_terms,
                    tf_val,
                )

        if output_path:
            if overwrite:
                delete_output_path_if_exists(sc, output_path)
            tf_rdd.map(format_tf_json_line).saveAsTextFile(output_path)
            logger.info("Saved TF JSONL partitions to: %s", output_path)

        elapsed = time.perf_counter() - start_time
        logger.info("Completed PySpark TF Stage in %.2fs", elapsed)
        return {
            "num_docs": int(num_docs),
            "total_raw_tokens": int(total_raw_tokens),
            "unique_term_doc_pairs": int(unique_term_doc_pairs),
            "combiner_reduction_pct": float(combiner_reduction_pct),
            "elapsed_sec": float(elapsed),
        }
    finally:
        spark.stop()


# ============================================================================
# 3. Deterministic Partition Simulator (For fast host testing without JVM)
# ============================================================================


def simulate_tf_pipeline_in_memory(
    raw_lines: Iterable[str],
    num_simulated_partitions: int = 3,
) -> list[TFRecord]:
    """Execute the exact same pure Mapper, Map-side Combiner, and Reducer functions
    across `num_simulated_partitions` in pure Python for fast local verification.
    """
    lines_list = list(raw_lines)
    partitions: list[list[str]] = [
        lines_list[i::num_simulated_partitions]
        for i in range(max(1, num_simulated_partitions))
    ]

    # Step 1: Parse & Map-side deduplicate doc_id per partition, then shuffle-reduce
    global_docs: dict[str, list[str]] = {}
    for part in partitions:
        local_docs: dict[str, list[str]] = {}
        for line in part:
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

    # Distribute unique documents across simulated Executor partitions
    doc_items = list(global_docs.items())
    doc_partitions = [
        doc_items[i::num_simulated_partitions]
        for i in range(max(1, num_simulated_partitions))
    ]

    # Step 2: Emit raw occurrences & run Map-side Combiner inside each partition
    map_combined_partitions: list[dict[tuple[str, str], tuple[int, int]]] = []
    for doc_part in doc_partitions:
        local_combiner: dict[tuple[str, str], tuple[int, int]] = {}
        for doc_pair in doc_part:
            for key, val in emit_term_occurrences(doc_pair):
                if key in local_combiner:
                    local_combiner[key] = combine_term_counts(local_combiner[key], val)
                else:
                    local_combiner[key] = val
        map_combined_partitions.append(local_combiner)

    # Step 3: Shuffle & Reducer aggregation across partitions
    global_combined: dict[tuple[str, str], tuple[int, int]] = {}
    for local_combiner in map_combined_partitions:
        for key, val in local_combiner.items():
            if key in global_combined:
                global_combined[key] = combine_term_counts(global_combined[key], val)
            else:
                global_combined[key] = val

    # Step 4: Normalize into TFRecord tuples sorted deterministically
    records = [build_tf_record(item) for item in global_combined.items()]
    records.sort(key=lambda rec: (-rec[4], rec[0], rec[1]))
    return records


def run_self_test() -> None:
    """Verify T10 against the N=2 Data Contract toy walkthrough and mock_clean_10.jsonl."""
    toy_lines = [
        '{"doc_id": "DocA", "url": "https://en.wikipedia.org/wiki/DocA", "total_terms": 4, "tokens": ["spark", "mapreduce", "spark", "hdfs"]}',
        '{"doc_id": "DocB", "url": "https://en.wikipedia.org/wiki/DocB", "total_terms": 3, "tokens": ["mapreduce", "hdfs", "hadoop"]}',
        # Duplicate doc_id should be ignored deterministically by keep_first_doc
        '{"doc_id": "DocA", "url": "https://en.wikipedia.org/wiki/DocA", "total_terms": 1, "tokens": ["corrupted"]}',
        # Empty document should be skipped safely without ZeroDivisionError
        '{"doc_id": "EmptyDoc", "url": "https://en.wikipedia.org/wiki/Empty", "total_terms": 0, "tokens": []}',
    ]

    records = simulate_tf_pipeline_in_memory(toy_lines, num_simulated_partitions=2)
    by_key = {(rec[0], rec[1]): rec for rec in records}

    assert len(by_key) == 6, f"Expected 6 unique (term, doc_id) pairs, got {len(by_key)}"
    assert abs(by_key[("spark", "DocA")][4] - 0.5) < 1e-12
    assert abs(by_key[("mapreduce", "DocA")][4] - 0.25) < 1e-12
    assert abs(by_key[("hdfs", "DocA")][4] - 0.25) < 1e-12
    assert abs(by_key[("mapreduce", "DocB")][4] - (1.0 / 3.0)) < 1e-12
    assert abs(by_key[("hdfs", "DocB")][4] - (1.0 / 3.0)) < 1e-12
    assert abs(by_key[("hadoop", "DocB")][4] - (1.0 / 3.0)) < 1e-12

    # Verify sum of TF across each document equals 1.0
    sums_by_doc: dict[str, float] = defaultdict(float)
    for _term, doc_id, _cnt, _tot, tf_val in records:
        sums_by_doc[doc_id] += tf_val
    for doc_id, tf_sum in sums_by_doc.items():
        assert abs(tf_sum - 1.0) < 1e-12, f"TF sum for {doc_id} != 1.0: {tf_sum}"

    logger.info("Toy Corpus (N=2) Data Contract check: PASSED")

    mock_path = Path(__file__).resolve().parents[1] / "data" / "mock" / "mock_clean_10.jsonl"
    if mock_path.exists():
        mock_lines = mock_path.read_text(encoding="utf-8").splitlines()
        mock_records = simulate_tf_pipeline_in_memory(mock_lines, num_simulated_partitions=3)
        mock_sums: dict[str, float] = defaultdict(float)
        raw_tokens_total = 0
        seen_docs: set[str] = set()
        for _term, doc_id, cnt, _tot, tf_val in mock_records:
            mock_sums[doc_id] += tf_val
            raw_tokens_total += cnt
            seen_docs.add(doc_id)

        assert len(seen_docs) == 10, f"Expected 10 docs in mock_clean_10.jsonl, got {len(seen_docs)}"
        for doc_id, tf_sum in mock_sums.items():
            assert abs(tf_sum - 1.0) < 1e-12, f"TF sum for {doc_id} != 1.0: {tf_sum}"

        reduction = (1.0 - len(mock_records) / raw_tokens_total) * 100.0
        logger.info(
            "mock_clean_10.jsonl check: PASSED | Docs=%d | RawTokens=%d | "
            "CombinedPairs=%d (%.1f%% Map-side Combiner reduction)",
            len(seen_docs),
            raw_tokens_total,
            len(mock_records),
            reduction,
        )
        for rank, rec in enumerate(mock_records[:10], start=1):
            logger.info(
                "  #%02d | doc=%-28s | term=%-16s | count=%4d / %-5d | tf=%.6f",
                rank,
                rec[1],
                rec[0],
                rec[2],
                rec[3],
                rec[4],
            )


# ============================================================================
# 4. CLI Entrypoint (`spark-submit` & `python -m spark_jobs.tf_stage`)
# ============================================================================


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Task T10: Compute per-document Term Frequency TF(t, d) in PySpark."
    )
    parser.add_argument(
        "--input",
        type=str,
        default="data/mock/mock_clean_10.jsonl",
        help="Input Stage 2 CleanDocument JSONL path (local or hdfs://namenode:9000/data/clean/).",
    )
    parser.add_argument(
        "--output",
        type=str,
        default=None,
        help="Optional output directory (Spark) or .jsonl file (local mode) for TF JSONL records.",
    )
    parser.add_argument(
        "--master",
        type=str,
        default=None,
        help="Optional Spark master URI override (e.g., 'local[*]' or 'spark://spark-master:7077').",
    )
    parser.add_argument(
        "--partitions",
        type=int,
        default=None,
        help="Optional number of RDD partitions.",
    )
    parser.add_argument(
        "--top",
        type=int,
        default=10,
        help="Log top-K (term, doc_id) pairs ranked by TF (0 to disable).",
    )
    parser.add_argument(
        "--overwrite",
        action="store_true",
        help="Overwrite output path if it already exists.",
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
        help="Run built-in Data Contract & mock_clean_10.jsonl verification suite.",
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
            "--master spark://spark-master:7077 /workspace/spark_jobs/tf_stage.py "
            "--input /workspace/data/mock/mock_clean_10.jsonl"
        )
        return 1

    if args.engine == "spark" or (args.engine == "auto" and has_pyspark):
        run_spark_tf_stage(
            input_path=args.input,
            output_path=args.output,
            master=args.master,
            num_partitions=args.partitions,
            overwrite=args.overwrite,
            top_k=args.top,
        )
        return 0

    # Fallback: args.engine == "local" or PySpark unavailable on host OS
    logger.info(
        "PySpark not found in host Python; running pure-Python Map-side Combiner simulator on %s",
        args.input,
    )
    input_file = Path(args.input)
    raw_lines = input_file.read_text(encoding="utf-8").splitlines()
    records = simulate_tf_pipeline_in_memory(
        raw_lines,
        num_simulated_partitions=args.partitions or 3,
    )

    if args.top > 0:
        logger.info("Top %d (term, doc_id) entries by TF score:", min(args.top, len(records)))
        for rank, rec in enumerate(records[: args.top], start=1):
            logger.info(
                "  #%02d | doc=%-28s | term=%-16s | count=%4d / %-5d | tf=%.6f",
                rank,
                rec[1],
                rec[0],
                rec[2],
                rec[3],
                rec[4],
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
                out_f.write(format_tf_json_line(rec) + "\n")
        logger.info("Wrote %d TF JSONL lines to %s", len(records), out_path)

    return 0


if __name__ == "__main__":
    sys.exit(main())
