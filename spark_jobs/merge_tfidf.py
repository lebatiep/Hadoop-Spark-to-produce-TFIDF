"""Stage 3B: Global Merged TF-IDF (`MergedTermTFIDF`) in PySpark.

Reads Stage 3A `TermDocTFIDF` JSONL records from HDFS or local storage:
    {"term": "mapreduce", "doc_id": "MapReduce", "tf": 0.0413, "idf": 0.5108, "tfidf": 0.0211}

Groups postings by `term` and emits one `MergedTermTFIDF` JSONL record per term:
    {"term": "mapreduce", "df": 6, "idf": 0.5108256237659907,
     "max_tfidf": 0.02112304352840899, "mean_tfidf": 0.00841920114502131,
     "sum_tfidf": 0.05051520687012786,
     "top_docs": [["MapReduce", 0.02112304352840899], ...]}

Design notes:
1. `aggregateByKey` is used instead of `groupByKey`; each accumulator stores only
   `df`, `sum_tfidf`, `max_tfidf`, and the bounded top-K `(doc_id, tfidf)` pairs.
2. `N` is derived from the distinct `doc_id` values in the Stage 3A input and
   `idf = ln(N / df)` is recomputed for the merged corpus.
3. Zero-score terms (`idf == 0.0`) are retained so vocabulary and key sets match
   Stage 3A exactly.
4. Output is globally sorted by `(-max_tfidf, term)` before writing partitions.
5. The Stage 3A `idf` is retained per term only to log a warning if the
   recomputed `idf` drifts (for example, a union of runs with different `N`).
"""

from __future__ import annotations

import argparse
import json
import logging
import math
import sys
import time
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Iterable, NamedTuple, Tuple

_REPO_ROOT = str(Path(__file__).resolve().parents[1])
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)

from spark_jobs.tf_stage import (
    create_spark_session,
    delete_output_path_if_exists,
)
from spark_jobs.tfidf_pipeline import (
    DEFAULT_LOCAL_MOCK_INPUT,
    format_tfidf_json_line,
    hdfs_path_exists_and_nonempty,
    simulate_tfidf_pipeline_in_memory,
)

if TYPE_CHECKING:
    from pyspark import RDD, SparkContext

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("merge_tfidf")

DEFAULT_HDFS_PER_DOC_INPUT = "hdfs://namenode:9000/output/per_doc_tfidf"
DEFAULT_HDFS_MERGED_OUTPUT = "hdfs://namenode:9000/output/merged_tfidf"
DEFAULT_TOP_K = 10
DEFAULT_LOCAL_MOCK_PATH = Path(__file__).resolve().parents[1] / DEFAULT_LOCAL_MOCK_INPUT

# Tuple layouts:
#   DocScore = (doc_id, tfidf)              -- stored in top_docs
#   Posting  = (doc_id, tfidf, source_idf)  -- read from Stage 3A
DocScore = Tuple[str, float]
Posting = Tuple[str, float, float]


class TermAccumulator(NamedTuple):
    """Bounded per-term accumulator used by `aggregateByKey`.

    `top_docs` never grows beyond `top_k`, so a high-DF term does not materialize
    its full posting list in memory. `min_source_idf`/`max_source_idf` retain the
    Stage 3A `idf` range so `finalize_term` can warn if the recomputed `idf`
    drifts from the value produced upstream.
    """

    df: int
    sum_tfidf: float
    max_tfidf: float
    top_docs: Tuple[DocScore, ...]
    min_source_idf: float = math.inf
    max_source_idf: float = -math.inf


class MergedRecord(NamedTuple):
    """One Stage 3B `MergedTermTFIDF` record."""

    term: str
    df: int
    idf: float
    max_tfidf: float
    mean_tfidf: float
    sum_tfidf: float
    top_docs: Tuple[DocScore, ...]


ZERO_ACCUMULATOR = TermAccumulator(
    df=0,
    sum_tfidf=0.0,
    max_tfidf=0.0,
    top_docs=(),
)


# ============================================================================
# 1. Pure Worker Functions (Top-level, stateless, safe for PySpark cloudpickle)
# ============================================================================


def parse_tfidf_line(raw_line: str) -> list[tuple[str, Posting]]:
    """Parse one Stage 3A `TermDocTFIDF` JSONL line into `[(term, posting)]`.

    A posting is `(doc_id, tfidf, source_idf)`. Malformed JSON or missing/empty
    `term`/`doc_id`/`idf`/`tfidf` fields are skipped with a warning. A
    syntactically valid but semantically invalid `tfidf` or `idf` (negative,
    NaN, or infinite) raises `ValueError` so corrupt data fails the job instead
    of silently changing `df`, `idf`, and the aggregate scores.
    """
    if not raw_line:
        return []
    stripped = raw_line.strip()
    if not stripped:
        return []

    try:
        payload = json.loads(stripped)
    except json.JSONDecodeError:
        logger.warning("Skipping malformed Stage 3A JSONL line: %.120s", stripped)
        return []

    if not isinstance(payload, dict):
        logger.warning("Skipping non-object Stage 3A JSONL line: %.120s", stripped)
        return []

    raw_term = payload.get("term")
    raw_doc_id = payload.get("doc_id")
    raw_tfidf = payload.get("tfidf")
    raw_idf = payload.get("idf")

    if not isinstance(raw_term, str) or not raw_term.strip():
        logger.warning("Skipping Stage 3A line with missing/empty term: %.120s", stripped)
        return []
    if not isinstance(raw_doc_id, str) or not raw_doc_id.strip():
        logger.warning("Skipping Stage 3A line with missing/empty doc_id: %.120s", stripped)
        return []
    if isinstance(raw_tfidf, bool) or not isinstance(raw_tfidf, (int, float)):
        logger.warning("Skipping Stage 3A line with missing/non-numeric tfidf: %.120s", stripped)
        return []
    if isinstance(raw_idf, bool) or not isinstance(raw_idf, (int, float)):
        logger.warning("Skipping Stage 3A line with missing/non-numeric idf: %.120s", stripped)
        return []

    term = raw_term.strip()
    doc_id = raw_doc_id.strip()
    tfidf = float(raw_tfidf)
    source_idf = float(raw_idf)
    if not math.isfinite(tfidf) or tfidf < 0.0:
        raise ValueError(
            f"Invalid Stage 3A tfidf={tfidf!r} for term={term!r}, doc_id={doc_id!r}; "
            "expected a finite non-negative number."
        )
    if not math.isfinite(source_idf) or source_idf < 0.0:
        raise ValueError(
            f"Invalid Stage 3A idf={source_idf!r} for term={term!r}, doc_id={doc_id!r}; "
            "expected a finite non-negative number."
        )

    return [(term, (doc_id, tfidf, source_idf))]


def update_top_docs(
    top_docs: Tuple[DocScore, ...],
    doc_id: str,
    tfidf: float,
    top_k: int = DEFAULT_TOP_K,
) -> tuple[DocScore, ...]:
    """Insert one posting into a bounded top-K list sorted by `(-tfidf, doc_id)`."""
    if top_k <= 0:
        raise ValueError(f"top_k must be >= 1, got {top_k}")
    combined = top_docs + ((doc_id, float(tfidf)),)
    return tuple(sorted(combined, key=lambda item: (-item[1], item[0]))[:top_k])


def merge_top_docs(
    top_docs_a: tuple[DocScore, ...],
    top_docs_b: tuple[DocScore, ...],
    top_k: int = DEFAULT_TOP_K,
) -> tuple[DocScore, ...]:
    """Merge two bounded top-K lists into one bounded list."""
    if top_k <= 0:
        raise ValueError(f"top_k must be >= 1, got {top_k}")
    return tuple(
        sorted(top_docs_a + top_docs_b, key=lambda item: (-item[1], item[0]))[:top_k]
    )


def accumulate_posting(
    accumulator: TermAccumulator,
    posting: Posting,
    top_k: int = DEFAULT_TOP_K,
) -> TermAccumulator:
    """Add one `(doc_id, tfidf, source_idf)` posting to a term accumulator."""
    doc_id, tfidf, source_idf = posting
    return TermAccumulator(
        df=accumulator.df + 1,
        sum_tfidf=accumulator.sum_tfidf + tfidf,
        max_tfidf=max(accumulator.max_tfidf, tfidf),
        top_docs=update_top_docs(accumulator.top_docs, doc_id, tfidf, top_k),
        min_source_idf=min(accumulator.min_source_idf, source_idf),
        max_source_idf=max(accumulator.max_source_idf, source_idf),
    )


def merge_accumulators(
    accumulator_a: TermAccumulator,
    accumulator_b: TermAccumulator,
    top_k: int = DEFAULT_TOP_K,
) -> TermAccumulator:
    """Associative/commutative combiner for two term accumulators."""
    return TermAccumulator(
        df=accumulator_a.df + accumulator_b.df,
        sum_tfidf=accumulator_a.sum_tfidf + accumulator_b.sum_tfidf,
        max_tfidf=max(accumulator_a.max_tfidf, accumulator_b.max_tfidf),
        top_docs=merge_top_docs(accumulator_a.top_docs, accumulator_b.top_docs, top_k),
        min_source_idf=min(accumulator_a.min_source_idf, accumulator_b.min_source_idf),
        max_source_idf=max(accumulator_a.max_source_idf, accumulator_b.max_source_idf),
    )


def finalize_term(
    term: str,
    accumulator: TermAccumulator,
    num_docs: int,
) -> MergedRecord:
    """Finalize one term into a `MergedRecord`.

    `df > N` indicates duplicate `(term, doc_id)` records or a corrupt Stage 3A
    input; raising here prevents publishing a negative `idf` or an inflated
    document frequency.
    """
    if num_docs <= 0:
        raise ValueError(f"Cannot finalize term {term!r}: N={num_docs} must be >= 1")
    if accumulator.df <= 0:
        raise ValueError(f"Cannot finalize term {term!r}: df={accumulator.df} must be >= 1")
    if accumulator.df > num_docs:
        raise ValueError(
            f"Term {term!r} has df={accumulator.df} > N={num_docs}; "
            "Stage 3A likely contains duplicate (term, doc_id) records."
        )

    idf = math.log(float(num_docs) / float(accumulator.df))
    mean_tfidf = accumulator.sum_tfidf / float(accumulator.df)

    # Optional consistency check: Stage 3A should already contain this exact
    # term-level IDF. Warn (do not fail) if the recomputed value drifts, which
    # usually means the Stage 3A input was unioned from runs with different N.
    if math.isfinite(accumulator.min_source_idf):
        if accumulator.max_source_idf - accumulator.min_source_idf > 1e-9:
            logger.warning(
                "Stage 3A idf is inconsistent for term %r: min=%.12f max=%.12f",
                term,
                accumulator.min_source_idf,
                accumulator.max_source_idf,
            )
        elif abs(idf - accumulator.min_source_idf) > 1e-9:
            logger.warning(
                "Recomputed idf for term %r (%.12f) differs from Stage 3A idf (%.12f)",
                term,
                idf,
                accumulator.min_source_idf,
            )

    return MergedRecord(
        term=term,
        df=accumulator.df,
        idf=idf,
        max_tfidf=accumulator.max_tfidf,
        mean_tfidf=mean_tfidf,
        sum_tfidf=accumulator.sum_tfidf,
        top_docs=accumulator.top_docs,
    )


def format_merged_json_line(record: MergedRecord) -> str:
    """Serialize a `MergedRecord` into one Stage 3B JSONL line (full float64 precision)."""
    payload = {
        "term": record.term,
        "df": record.df,
        "idf": record.idf,
        "max_tfidf": record.max_tfidf,
        "mean_tfidf": record.mean_tfidf,
        "sum_tfidf": record.sum_tfidf,
        "top_docs": [[doc_id, score] for doc_id, score in record.top_docs],
    }
    return json.dumps(payload, ensure_ascii=False)


# ============================================================================
# 2. Distributed PySpark RDD DAG
# ============================================================================


def load_postings_rdd(
    sc: SparkContext,
    input_path: str,
    num_partitions: int | None = None,
) -> RDD[tuple[str, Posting]]:
    """Read Stage 3A JSONL and emit `(term, (doc_id, tfidf, source_idf))` postings."""
    raw_lines_rdd = (
        sc.textFile(input_path, minPartitions=num_partitions)
        if num_partitions
        else sc.textFile(input_path)
    )
    return raw_lines_rdd.flatMap(parse_tfidf_line)


def count_distinct_docs(postings_rdd: RDD[tuple[str, Posting]]) -> int:
    """Count distinct `doc_id` values in the Stage 3A postings."""
    return int(postings_rdd.map(lambda item: item[1][0]).distinct().count())


def compute_merged_rdd(
    sc: SparkContext,
    postings_rdd: RDD[tuple[str, Posting]],
    num_docs: int,
    num_partitions: int,
    top_k: int = DEFAULT_TOP_K,
) -> tuple[RDD[MergedRecord], object]:
    """Build the `aggregateByKey` DAG and return `(merged_rdd, n_broadcast)`.

    The caller owns both the returned RDD and broadcast variable and must
    `.unpersist()` them after the terminal actions finish.
    """
    if top_k <= 0:
        raise ValueError(f"top_k must be >= 1, got {top_k}")

    n_broadcast = sc.broadcast(int(num_docs))
    seq_func = partial(accumulate_posting, top_k=top_k)
    comb_func = partial(merge_accumulators, top_k=top_k)

    accumulator_rdd = postings_rdd.aggregateByKey(
        ZERO_ACCUMULATOR,
        seq_func,
        comb_func,
        numPartitions=num_partitions,
    )
    merged_rdd = accumulator_rdd.map(
        lambda item: finalize_term(item[0], item[1], n_broadcast.value)
    )
    return merged_rdd, n_broadcast


def resolve_spark_paths(
    sc: SparkContext,
    input_path: str | None,
    output_path: str | None,
) -> tuple[str, str | None]:
    """Resolve Stage 3A input and Stage 3B output paths for Spark mode."""
    if input_path:
        resolved_output = output_path
        if resolved_output is None and input_path.startswith("hdfs://"):
            resolved_output = DEFAULT_HDFS_MERGED_OUTPUT
        return input_path, resolved_output

    if hdfs_path_exists_and_nonempty(sc, DEFAULT_HDFS_PER_DOC_INPUT):
        return DEFAULT_HDFS_PER_DOC_INPUT, output_path or DEFAULT_HDFS_MERGED_OUTPUT

    raise FileNotFoundError(
        f"Stage 3A output not found at {DEFAULT_HDFS_PER_DOC_INPUT} "
        "(or HDFS is unreachable). Run spark_jobs/tfidf_pipeline.py first "
        "or pass --input explicitly."
    )


def log_top_terms(records: list[MergedRecord], top_n: int) -> None:
    """Log the highest-signal merged terms."""
    if top_n <= 0 or not records:
        return
    logger.info("Top %d merged terms ranked by max_tfidf:", min(top_n, len(records)))
    for rank, record in enumerate(records[:top_n], start=1):
        top_doc_id, top_doc_score = record.top_docs[0] if record.top_docs else ("", 0.0)
        logger.info(
            "  #%02d | term=%-20s | df=%4d | idf=%.6f | max=%.6f | "
            "mean=%.6f | sum=%.6f | top=%s(%.6f)",
            rank,
            record.term,
            record.df,
            record.idf,
            record.max_tfidf,
            record.mean_tfidf,
            record.sum_tfidf,
            top_doc_id,
            top_doc_score,
        )


def run_spark_merge_tfidf(
    input_path: str | None = None,
    output_path: str | None = None,
    master: str | None = None,
    num_partitions: int | None = None,
    overwrite: bool = False,
    top_k: int = DEFAULT_TOP_K,
    log_top: int = 10,
) -> dict[str, int | float]:
    """Execute the Stage 3B merged TF-IDF job on Apache Spark."""
    start_time = time.perf_counter()
    spark = create_spark_session(app_name="WikiTFIDF-MergeStage", master=master)
    sc = spark.sparkContext
    sc.setLogLevel("WARN")

    postings_rdd = None
    merged_rdd = None
    n_broadcast = None

    try:
        resolved_input, resolved_output = resolve_spark_paths(
            sc, input_path=input_path, output_path=output_path
        )
        target_partitions = num_partitions or max(sc.defaultParallelism, 3)

        logger.info(
            "Starting Spark Merge Stage | input=%s | output=%s | partitions=%d | top_k=%d",
            resolved_input,
            resolved_output or "(none)",
            target_partitions,
            top_k,
        )

        postings_rdd = load_postings_rdd(
            sc,
            input_path=resolved_input,
            num_partitions=target_partitions,
        ).cache()

        num_docs = count_distinct_docs(postings_rdd)
        if num_docs == 0:
            logger.warning("Stage 3A input at %s contains 0 postings.", resolved_input)
            if resolved_output:
                if overwrite:
                    delete_output_path_if_exists(sc, resolved_output)
                sc.emptyRDD().saveAsTextFile(resolved_output)
                logger.info("Saved empty Stage 3B output to: %s", resolved_output)
            elapsed = time.perf_counter() - start_time
            return {
                "num_docs": 0,
                "num_terms": 0,
                "total_postings": 0,
                "elapsed_sec": float(elapsed),
            }

        total_postings = int(postings_rdd.count())
        merged_rdd, n_broadcast = compute_merged_rdd(
            sc=sc,
            postings_rdd=postings_rdd,
            num_docs=num_docs,
            num_partitions=target_partitions,
            top_k=top_k,
        )
        merged_rdd = merged_rdd.cache()
        num_terms = int(merged_rdd.count())

        logger.info(
            "Merge DAG Summary | Unique Docs (N): %d | Distinct Terms (|V|): %d | "
            "Stage 3A Postings: %d",
            num_docs,
            num_terms,
            total_postings,
        )

        if log_top > 0 and num_terms > 0:
            top_records = merged_rdd.takeOrdered(
                log_top,
                key=lambda record: (-record.max_tfidf, record.term),
            )
            log_top_terms(list(top_records), log_top)

        if resolved_output:
            if overwrite:
                delete_output_path_if_exists(sc, resolved_output)
            sorted_rdd = merged_rdd.sortBy(
                lambda record: (-record.max_tfidf, record.term),
                numPartitions=target_partitions,
            )
            sorted_rdd.map(format_merged_json_line).saveAsTextFile(resolved_output)
            logger.info("Saved Stage 3B MergedTermTFIDF JSONL to: %s", resolved_output)

        elapsed = time.perf_counter() - start_time
        logger.info("Completed Spark Merge Stage in %.2fs", elapsed)
        return {
            "num_docs": num_docs,
            "num_terms": num_terms,
            "total_postings": total_postings,
            "elapsed_sec": float(elapsed),
        }
    finally:
        if merged_rdd is not None:
            merged_rdd.unpersist()
        if postings_rdd is not None:
            postings_rdd.unpersist()
        if n_broadcast is not None:
            n_broadcast.unpersist()
        spark.stop()


# ============================================================================
# 3. Deterministic Partition Simulator (Fast host testing without JVM)
# ============================================================================


def simulate_merge_pipeline_in_memory(
    raw_lines: Iterable[str],
    num_simulated_partitions: int = 3,
    top_k: int = DEFAULT_TOP_K,
) -> tuple[int, list[MergedRecord]]:
    """Execute the same pure accumulator functions across simulated partitions.

    Returns `(num_docs, merged_records)` sorted by `(-max_tfidf, term)`.
    """
    if top_k <= 0:
        raise ValueError(f"top_k must be >= 1, got {top_k}")

    postings: list[tuple[str, Posting]] = []
    doc_ids: set[str] = set()
    for line in raw_lines:
        for term, posting in parse_tfidf_line(line):
            postings.append((term, posting))
            doc_ids.add(posting[0])

    if not postings:
        return 0, []

    num_docs = len(doc_ids)
    partition_count = max(1, num_simulated_partitions)

    # Hash-partition by term, mirroring the Spark shuffle.
    term_partitions: list[list[tuple[str, Posting]]] = [
        [] for _ in range(partition_count)
    ]
    for term, posting in postings:
        bucket = sum(term.encode("utf-8")) % partition_count
        term_partitions[bucket].append((term, posting))

    # Map-side combine inside each simulated partition.
    local_accumulators: list[dict[str, TermAccumulator]] = []
    for partition in term_partitions:
        accumulators: dict[str, TermAccumulator] = {}
        for term, posting in partition:
            accumulator = accumulators.get(term, ZERO_ACCUMULATOR)
            accumulators[term] = accumulate_posting(accumulator, posting, top_k)
        local_accumulators.append(accumulators)

    # Shuffle/merge accumulators across partitions.
    global_accumulators: dict[str, TermAccumulator] = {}
    for accumulators in local_accumulators:
        for term, accumulator in accumulators.items():
            global_accumulators[term] = merge_accumulators(
                global_accumulators.get(term, ZERO_ACCUMULATOR),
                accumulator,
                top_k,
            )

    records = [
        finalize_term(term, accumulator, num_docs)
        for term, accumulator in global_accumulators.items()
    ]
    records.sort(key=lambda record: (-record.max_tfidf, record.term))
    return num_docs, records


# ============================================================================
# 4. Built-in Self-Test
# ============================================================================


def run_self_test() -> None:
    """Verify Stage 3B against the N=2 toy walkthrough and mock_clean_10.jsonl."""
    toy_stage3a_lines = [
        '{"term": "spark", "doc_id": "DocA", "tf": 0.5, "idf": 0.6931471805599453, "tfidf": 0.34657359027997264}',
        '{"term": "hadoop", "doc_id": "DocB", "tf": 0.3333333333333333, "idf": 0.6931471805599453, "tfidf": 0.23104906018664842}',
        '{"term": "mapreduce", "doc_id": "DocA", "tf": 0.25, "idf": 0.0, "tfidf": 0.0}',
        '{"term": "mapreduce", "doc_id": "DocB", "tf": 0.3333333333333333, "idf": 0.0, "tfidf": 0.0}',
        '{"term": "hdfs", "doc_id": "DocA", "tf": 0.25, "idf": 0.0, "tfidf": 0.0}',
        '{"term": "hdfs", "doc_id": "DocB", "tf": 0.3333333333333333, "idf": 0.0, "tfidf": 0.0}',
    ]

    num_docs, records = simulate_merge_pipeline_in_memory(
        toy_stage3a_lines,
        num_simulated_partitions=3,
        top_k=10,
    )
    assert num_docs == 2, f"Expected N=2, got {num_docs}"
    assert len(records) == 4, f"Expected 4 merged terms, got {len(records)}"
    assert [record.term for record in records] == ["spark", "hadoop", "hdfs", "mapreduce"]

    by_term = {record.term: record for record in records}
    ln2 = math.log(2.0)

    spark_record = by_term["spark"]
    assert spark_record.df == 1
    assert abs(spark_record.idf - ln2) < 1e-15
    assert abs(spark_record.max_tfidf - 0.34657359027997264) < 1e-15
    assert abs(spark_record.mean_tfidf - 0.34657359027997264) < 1e-15
    assert abs(spark_record.sum_tfidf - 0.34657359027997264) < 1e-15
    assert spark_record.top_docs == (("DocA", 0.34657359027997264),)

    hadoop_record = by_term["hadoop"]
    assert hadoop_record.df == 1
    assert abs(hadoop_record.idf - ln2) < 1e-15
    assert abs(hadoop_record.max_tfidf - 0.23104906018664842) < 1e-15
    assert abs(hadoop_record.mean_tfidf - 0.23104906018664842) < 1e-15
    assert abs(hadoop_record.sum_tfidf - 0.23104906018664842) < 1e-15
    assert hadoop_record.top_docs == (("DocB", 0.23104906018664842),)

    for term in ("hdfs", "mapreduce"):
        record = by_term[term]
        assert record.df == 2
        assert record.idf == 0.0
        assert record.max_tfidf == 0.0
        assert record.mean_tfidf == 0.0
        assert record.sum_tfidf == 0.0
        assert record.top_docs == (("DocA", 0.0), ("DocB", 0.0))

    logger.info("Toy Corpus (N=2) Stage 3B Data Contract check: PASSED")

    if not DEFAULT_LOCAL_MOCK_PATH.exists():
        logger.warning("Mock dataset not found at %s; skipping mock self-test.", DEFAULT_LOCAL_MOCK_PATH)
        return

    mock_lines = DEFAULT_LOCAL_MOCK_PATH.read_text(encoding="utf-8").splitlines()
    _stage3a_docs, stage3a_records = simulate_tfidf_pipeline_in_memory(
        mock_lines,
        num_simulated_partitions=3,
    )
    stage3a_lines = [format_tfidf_json_line(record) for record in stage3a_records]

    n_mock, merged_records = simulate_merge_pipeline_in_memory(
        stage3a_lines,
        num_simulated_partitions=3,
        top_k=10,
    )
    vocab_size = len({record[0] for record in stage3a_records})
    assert n_mock == 10, f"Expected N=10, got {n_mock}"
    assert len(merged_records) == vocab_size, (
        f"Expected {vocab_size} merged terms, got {len(merged_records)}"
    )

    for record in merged_records:
        assert record.df >= 1
        assert record.idf >= 0.0
        assert abs(record.mean_tfidf - record.sum_tfidf / float(record.df)) < 1e-15
        assert record.max_tfidf <= record.sum_tfidf + 1e-15
        assert len(record.top_docs) <= 10
        assert record.top_docs == tuple(
            sorted(record.top_docs, key=lambda item: (-item[1], item[0]))
        )

    logger.info(
        "mock_clean_10.jsonl Stage 3B check: PASSED | N=%d | |V|=%d | Merged Terms=%d",
        n_mock,
        vocab_size,
        len(merged_records),
    )
    log_top_terms(merged_records, 10)


# ============================================================================
# 5. CLI Entrypoint (`spark-submit` & `python -m spark_jobs.merge_tfidf`)
# ============================================================================


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Stage 3B: Merge per-document TF-IDF into global MergedTermTFIDF."
    )
    parser.add_argument(
        "--input",
        type=str,
        default=None,
        help=(
            "Stage 3A TermDocTFIDF JSONL path. In Spark mode defaults to "
            f"{DEFAULT_HDFS_PER_DOC_INPUT} when populated; in local mode omit it "
            "to derive Stage 3A from data/mock/mock_clean_10.jsonl."
        ),
    )
    parser.add_argument(
        "--output",
        type=str,
        default=None,
        help=(
            "Stage 3B output path. Defaults to "
            f"{DEFAULT_HDFS_MERGED_OUTPUT} when the input is an HDFS path."
        ),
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
        help="Number of RDD partitions (Spark) or simulated partitions (local).",
    )
    parser.add_argument(
        "--top-k",
        type=int,
        default=DEFAULT_TOP_K,
        help="Number of top documents stored per term in top_docs (default: 10).",
    )
    parser.add_argument(
        "--top",
        type=int,
        default=10,
        help="Log top-K merged terms ranked by max_tfidf (0 to disable).",
    )
    parser.add_argument(
        "--overwrite",
        action="store_true",
        help="Overwrite the output path/file if it already exists.",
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
        help="Run the built-in Stage 3B Data Contract and mock_clean_10.jsonl checks.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)

    if args.self_test:
        run_self_test()
        return 0

    if args.top_k <= 0:
        logger.error("--top-k must be >= 1, got %d", args.top_k)
        return 2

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
            "--master spark://spark-master:7077 /workspace/spark_jobs/merge_tfidf.py "
            "--input hdfs://namenode:9000/output/per_doc_tfidf "
            "--output hdfs://namenode:9000/output/merged_tfidf --overwrite"
        )
        return 1

    if args.engine == "spark" or (args.engine == "auto" and has_pyspark):
        try:
            run_spark_merge_tfidf(
                input_path=args.input,
                output_path=args.output,
                master=args.master,
                num_partitions=args.partitions,
                overwrite=args.overwrite,
                top_k=args.top_k,
                log_top=args.top,
            )
        except FileNotFoundError as exc:
            logger.error("%s", exc)
            return 1
        return 0

    # Local pure-Python engine (host OS without PySpark).
    if args.input and args.input.startswith("hdfs://"):
        logger.error("The local engine cannot read HDFS paths; use --engine spark.")
        return 1

    try:
        if args.input:
            input_file = Path(args.input)
            if not input_file.exists():
                logger.error("Input file not found: %s", input_file)
                return 1
            logger.info("Reading Stage 3A JSONL from %s", input_file)
            raw_lines = input_file.read_text(encoding="utf-8").splitlines()
        else:
            if not DEFAULT_LOCAL_MOCK_PATH.exists():
                logger.error("Mock dataset not found: %s", DEFAULT_LOCAL_MOCK_PATH)
                return 1
            logger.info(
                "No --input provided; deriving Stage 3A from mock dataset %s",
                DEFAULT_LOCAL_MOCK_PATH,
            )
            mock_lines = DEFAULT_LOCAL_MOCK_PATH.read_text(encoding="utf-8").splitlines()
            _num_docs, stage3a_records = simulate_tfidf_pipeline_in_memory(
                mock_lines,
                num_simulated_partitions=args.partitions or 3,
            )
            raw_lines = [format_tfidf_json_line(record) for record in stage3a_records]

        num_docs, records = simulate_merge_pipeline_in_memory(
            raw_lines,
            num_simulated_partitions=args.partitions or 3,
            top_k=args.top_k,
        )
        logger.info(
            "Merge Summary | Unique Docs (N): %d | Distinct Terms (|V|): %d",
            num_docs,
            len(records),
        )
        log_top_terms(records, args.top)

        if args.output:
            out_path = Path(args.output)
            if out_path.exists() and not args.overwrite:
                raise FileExistsError(
                    f"Output path '{out_path}' already exists. Pass --overwrite to replace it."
                )
            out_path.parent.mkdir(parents=True, exist_ok=True)
            with out_path.open("w", encoding="utf-8", newline="\n") as out_f:
                for record in records:
                    out_f.write(format_merged_json_line(record) + "\n")
            logger.info("Wrote %d Stage 3B JSONL lines to %s", len(records), out_path)
    except (FileExistsError, ValueError) as exc:
        logger.error("%s", exc)
        return 1

    return 0


if __name__ == "__main__":
    sys.exit(main())
