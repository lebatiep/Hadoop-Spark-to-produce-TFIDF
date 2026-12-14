"""Stage 3A (Part 1 - Task T10): Pooled / Merged-Document Term Frequency TF(t) in PySpark.

Implements Dr. Tran Giang Son's Merged Corpus Term Frequency specification:
All valid cleaned Wikipedia documents d_1, ..., d_N are logically concatenated
into one single merged super-document D_merged of length:

    L_total = sum_{d=1..N} total_terms(d)
    count(t) = sum_{d=1..N} count(t in d)
    TF(t)    = count(t) / L_total

Reads Stage 2 CleanDocument JSONL records from HDFS or local storage:
    {"doc_id": "MapReduce", "url": "...", "total_terms": 2902, "tokens": [...]}

Uses Spark RDD Map-side Combiners (`reduceByKey` on key `term`) + `sc.broadcast(L_total)`
to aggregate global term counts across all partitions in memory, emitting:
    {"term": "mapreduce", "count": 412, "total_terms": 66150, "tf": 0.0062282690854119425}

Guarantees the probability-simplex invariant over the merged vocabulary V:
    sum_{t in V} TF(t) == 1.0

Also exposes `load_deduplicated_docs_rdd` and `compute_tf_rdd` for direct in-memory
chaining inside `spark_jobs/tfidf_pipeline.py` (Task T15).
"""

from __future__ import annotations

import argparse
import json
import logging
import operator
import sys
import time
from collections import Counter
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

# Flat tuple layout to minimize Python <-> JVM serialization overhead:
# (term, global_count_in_merged_corpus, total_corpus_terms, merged_tf_float64)
TFRecord = Tuple[str, int, int, float]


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
) -> Iterator[tuple[str, int]]:
    """Pre-aggregate one document's tokens and emit `(term, doc_term_count)` pairs.

    Logically concatenates all documents into one merged corpus while collapsing
    within-document repeats immediately in Python before Spark's `reduceByKey`
    Map-side Combiner sums counts across all documents in the partition.
    """
    _doc_id, tokens = doc_pair
    if not tokens:
        return
    for term, count in Counter(tokens).items():
        yield (term, int(count))


def combine_term_counts(count_a: int, count_b: int) -> int:
    """Associative & commutative combiner summing `count(t)` across the merged corpus."""
    return int(count_a) + int(count_b)


def build_tf_record(
    combined_item: tuple[str, int],
    total_corpus_terms: int,
) -> TFRecord:
    """Compute IEEE-754 float64 Merged Term Frequency `TF(t) = global_count / total_corpus_terms`."""
    if total_corpus_terms <= 0:
        raise ValueError(f"total_corpus_terms must be >= 1, got {total_corpus_terms}")
    term, global_count = combined_item
    tf_score = float(global_count) / float(total_corpus_terms)
    return (term, int(global_count), int(total_corpus_terms), tf_score)


def format_tf_json_line(record: TFRecord) -> str:
    """Serialize a `TFRecord` into a single-line UTF-8 JSON string (full float64 precision)."""
    term, global_count, total_corpus_terms, tf_score = record
    payload = {
        "term": term,
        "count": global_count,
        "total_terms": total_corpus_terms,
        "tf": tf_score,
    }
    return json.dumps(payload, ensure_ascii=False)


# ============================================================================
# 2. Distributed PySpark RDD DAG Transformations (Used by T10 & T15)
# ============================================================================


def create_spark_session(
    app_name: str = "WikiTFIDF-MergedTFStage",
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
    """Read Stage 2 CleanDocument JSONL and deduplicate by `doc_id`."""
    resolved_path = input_path
    if (
        "://" not in input_path
        and not input_path.startswith(("/data/", "/output/"))
        and Path(input_path).exists()
    ):
        resolved_path = Path(input_path).resolve().as_uri()
    raw_lines_rdd = (
        sc.textFile(resolved_path, minPartitions=num_partitions)
        if num_partitions
        else sc.textFile(resolved_path)
    )
    parsed_docs_rdd = raw_lines_rdd.flatMap(parse_clean_doc_line)
    if num_partitions:
        return parsed_docs_rdd.reduceByKey(keep_first_doc, numPartitions=num_partitions)
    return parsed_docs_rdd.reduceByKey(keep_first_doc)


def compute_corpus_stats(dedup_docs_rdd: RDD[tuple[str, list[str]]]) -> tuple[int, int]:
    """Compute `(num_docs, total_corpus_terms)` across all deduplicated documents in 1 pass."""
    if dedup_docs_rdd.isEmpty():
        return 0, 0
    num_docs, total_terms = dedup_docs_rdd.map(
        lambda pair: (1, len(pair[1]))
    ).reduce(lambda a, b: (a[0] + b[0], a[1] + b[1]))
    return int(num_docs), int(total_terms)


def compute_tf_rdd(
    dedup_docs_rdd: RDD[tuple[str, list[str]]],
    total_corpus_terms: int | None = None,
    num_partitions: int | None = None,
) -> RDD[TFRecord]:
    """Merge all documents into 1 virtual corpus and compute `TF(t) = count(t) / L_total`.

    Uses `reduceByKey(combine_term_counts)` (Map-side Combiner across all docs in
    each partition) and broadcasts `L_total` (`total_corpus_terms`) to Workers.
    """
    sc = dedup_docs_rdd.context
    if total_corpus_terms is None:
        _num_docs, resolved_total = compute_corpus_stats(dedup_docs_rdd)
    else:
        resolved_total = int(total_corpus_terms)

    if resolved_total <= 0:
        return sc.emptyRDD()

    l_bcast = sc.broadcast(resolved_total)
    bcast_ref = l_bcast

    doc_term_counts_rdd = dedup_docs_rdd.flatMap(emit_term_occurrences)
    if num_partitions:
        global_counts_rdd = doc_term_counts_rdd.reduceByKey(
            operator.add,
            numPartitions=num_partitions,
        )
    else:
        global_counts_rdd = doc_term_counts_rdd.reduceByKey(operator.add)

    return global_counts_rdd.map(
        lambda item: build_tf_record(item, bcast_ref.value)
    )


def run_spark_tf_stage(
    input_path: str,
    output_path: str | None = None,
    master: str | None = None,
    num_partitions: int | None = None,
    overwrite: bool = False,
    top_k: int = 10,
) -> dict[str, int | float]:
    """Execute the standalone PySpark Merged-Document Term Frequency job."""
    start_time = time.perf_counter()
    spark = create_spark_session(master=master)
    sc = spark.sparkContext
    sc.setLogLevel("WARN")

    dedup_docs_rdd = None
    tf_rdd = None

    try:
        logger.info("Reading Stage 2 CleanDocument JSONL from: %s", input_path)
        dedup_docs_rdd = load_deduplicated_docs_rdd(
            sc,
            input_path=input_path,
            num_partitions=num_partitions,
        ).cache()

        num_docs, total_raw_tokens = compute_corpus_stats(dedup_docs_rdd)
        tf_rdd = compute_tf_rdd(
            dedup_docs_rdd,
            total_corpus_terms=total_raw_tokens,
            num_partitions=num_partitions,
        ).cache()

        unique_terms = int(tf_rdd.count())
        combiner_reduction_pct = (
            (1.0 - (unique_terms / total_raw_tokens)) * 100.0
            if total_raw_tokens > 0
            else 0.0
        )

        logger.info(
            "Merged-Doc TF Summary | Merged Docs (N): %d | Total Merged Tokens (L): %d | "
            "Unique Terms (|V|): %d (%.1f%% Map-side Reduction)",
            num_docs,
            total_raw_tokens,
            unique_terms,
            combiner_reduction_pct,
        )

        if top_k > 0 and unique_terms > 0:
            top_records = tf_rdd.takeOrdered(
                top_k,
                key=lambda rec: (-rec[3], rec[0]),
            )
            logger.info("Top %d terms in merged super-document by TF(t):", len(top_records))
            for rank, (term, count, total_terms, tf_val) in enumerate(
                top_records, start=1
            ):
                logger.info(
                    "  #%02d | term=%-18s | global_count=%5d / %-7d | merged_tf=%.6f",
                    rank,
                    term,
                    count,
                    total_terms,
                    tf_val,
                )

        if output_path:
            if overwrite:
                delete_output_path_if_exists(sc, output_path)
            tf_rdd.map(format_tf_json_line).saveAsTextFile(output_path)
            logger.info("Saved Merged TF JSONL partitions to: %s", output_path)

        elapsed = time.perf_counter() - start_time
        logger.info("Completed PySpark Merged TF Stage in %.2fs", elapsed)
        return {
            "num_docs": int(num_docs),
            "total_raw_tokens": int(total_raw_tokens),
            "unique_terms": int(unique_terms),
            "combiner_reduction_pct": float(combiner_reduction_pct),
            "elapsed_sec": float(elapsed),
        }
    finally:
        if tf_rdd is not None:
            tf_rdd.unpersist()
        if dedup_docs_rdd is not None:
            dedup_docs_rdd.unpersist()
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

    # Step 1: Parse & deduplicate doc_id across partitions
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

    if not global_docs:
        return []

    # Total length L_total of all documents merged into 1 super-document
    total_corpus_terms = sum(len(tokens) for tokens in global_docs.values())
    if total_corpus_terms <= 0:
        return []

    doc_items = list(global_docs.items())
    doc_partitions = [
        doc_items[i::num_simulated_partitions]
        for i in range(max(1, num_simulated_partitions))
    ]

    # Step 2: Emit term counts & run Map-side Combiner across all docs inside each partition
    map_combined_partitions: list[dict[str, int]] = []
    for doc_part in doc_partitions:
        local_combiner: dict[str, int] = {}
        for doc_pair in doc_part:
            for term, cnt in emit_term_occurrences(doc_pair):
                if term in local_combiner:
                    local_combiner[term] = combine_term_counts(local_combiner[term], cnt)
                else:
                    local_combiner[term] = cnt
        map_combined_partitions.append(local_combiner)

    # Step 3: Shuffle & Reducer aggregation across partitions
    global_combined: dict[str, int] = {}
    for local_combiner in map_combined_partitions:
        for term, cnt in local_combiner.items():
            if term in global_combined:
                global_combined[term] = combine_term_counts(global_combined[term], cnt)
            else:
                global_combined[term] = cnt

    # Step 4: Normalize by merged corpus size L_total and sort deterministically
    records = [
        build_tf_record(item, total_corpus_terms)
        for item in global_combined.items()
    ]
    records.sort(key=lambda rec: (-rec[3], rec[0]))
    return records


def run_self_test() -> None:
    """Verify T10 Merged-Document TF against N=2 Toy Corpus and mock_clean_10.jsonl."""
    toy_lines = [
        '{"doc_id": "DocA", "url": "https://en.wikipedia.org/wiki/DocA", "total_terms": 4, "tokens": ["spark", "mapreduce", "spark", "hdfs"]}',
        '{"doc_id": "DocB", "url": "https://en.wikipedia.org/wiki/DocB", "total_terms": 3, "tokens": ["mapreduce", "hdfs", "hadoop"]}',
        # Duplicate doc_id ignored deterministically
        '{"doc_id": "DocA", "url": "https://en.wikipedia.org/wiki/DocA", "total_terms": 1, "tokens": ["corrupted"]}',
        # Empty document skipped safely
        '{"doc_id": "EmptyDoc", "url": "https://en.wikipedia.org/wiki/Empty", "total_terms": 0, "tokens": []}',
    ]

    # Merged doc has L_total = 4 + 3 = 7 tokens:
    # spark=2/7, mapreduce=2/7, hdfs=2/7, hadoop=1/7
    records = simulate_tf_pipeline_in_memory(toy_lines, num_simulated_partitions=2)
    by_term = {rec[0]: rec for rec in records}

    assert len(by_term) == 4, f"Expected 4 unique merged terms, got {len(by_term)}"
    assert by_term["spark"][1:3] == (2, 7) and abs(by_term["spark"][3] - (2.0 / 7.0)) < 1e-15
    assert by_term["mapreduce"][1:3] == (2, 7) and abs(by_term["mapreduce"][3] - (2.0 / 7.0)) < 1e-15
    assert by_term["hdfs"][1:3] == (2, 7) and abs(by_term["hdfs"][3] - (2.0 / 7.0)) < 1e-15
    assert by_term["hadoop"][1:3] == (1, 7) and abs(by_term["hadoop"][3] - (1.0 / 7.0)) < 1e-15

    total_tf_sum = sum(rec[3] for rec in records)
    assert abs(total_tf_sum - 1.0) < 1e-15, f"Merged TF sum != 1.0: {total_tf_sum}"
    logger.info("Toy Corpus (N=2 merged into L=7 tokens) check: PASSED")

    mock_path = Path(__file__).resolve().parents[1] / "data" / "mock" / "mock_clean_10.jsonl"
    if mock_path.exists():
        mock_lines = mock_path.read_text(encoding="utf-8").splitlines()
        mock_records = simulate_tf_pipeline_in_memory(mock_lines, num_simulated_partitions=3)
        raw_tokens_total = sum(rec[1] for rec in mock_records)
        merged_tf_sum = sum(rec[3] for rec in mock_records)

        assert abs(merged_tf_sum - 1.0) < 1e-12, f"Merged TF sum != 1.0: {merged_tf_sum}"
        reduction = (1.0 - len(mock_records) / raw_tokens_total) * 100.0
        logger.info(
            "mock_clean_10.jsonl Merged-Doc TF check: PASSED | TotalTokens(L)=%d | "
            "UniqueTerms(|V|)=%d (%.1f%% Combiner reduction) | Sum(TF)=%.12f",
            raw_tokens_total,
            len(mock_records),
            reduction,
            merged_tf_sum,
        )
        for rank, (term, cnt, tot, tf_val) in enumerate(mock_records[:10], start=1):
            logger.info(
                "  #%02d | term=%-18s | count=%5d / %-6d | merged_tf=%.6f",
                rank,
                term,
                cnt,
                tot,
                tf_val,
            )


# ============================================================================
# 4. CLI Entrypoint (`spark-submit` & `python -m spark_jobs.tf_stage`)
# ============================================================================


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Task T10: Merge all documents into 1 corpus and compute TF(t) in PySpark."
    )
    parser.add_argument(
        "--input",
        type=str,
        default="data/mock/mock_clean_10.jsonl",
        help="Input Stage 2 CleanDocument JSONL path (local or hdfs://master-node:9000/data/clean/).",
    )
    parser.add_argument(
        "--output",
        type=str,
        default=None,
        help="Optional output directory (Spark) or .jsonl file (local mode) for Merged TF JSONL.",
    )
    parser.add_argument(
        "--master",
        type=str,
        default=None,
        help="Optional Spark master URI override (e.g., 'local[*]' or 'spark://master-node:7077').",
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
        help="Log top-K terms ranked by Merged TF (0 to disable).",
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
        help="Run built-in Merged-Doc TF verification suite.",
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
            "spark_jobs/tf_stage.py --input hdfs://master-node:9000/data/clean"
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

    logger.info(
        "PySpark not found in host Python; running pure-Python Merged-Doc TF simulator on %s",
        args.input,
    )
    input_file = Path(args.input)
    raw_lines = input_file.read_text(encoding="utf-8").splitlines()
    records = simulate_tf_pipeline_in_memory(
        raw_lines,
        num_simulated_partitions=args.partitions or 3,
    )

    if args.top > 0:
        logger.info("Top %d terms in merged corpus by TF(t):", min(args.top, len(records)))
        for rank, (term, cnt, tot, tf_val) in enumerate(records[: args.top], start=1):
            logger.info(
                "  #%02d | term=%-18s | count=%5d / %-6d | merged_tf=%.6f",
                rank,
                term,
                cnt,
                tot,
                tf_val,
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
        logger.info("Wrote %d Merged TF JSONL lines to %s", len(records), out_path)

    return 0


if __name__ == "__main__":
    sys.exit(main())
