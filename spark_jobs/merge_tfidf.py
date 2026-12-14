"""Stage 3B: Global Merged TF-IDF Index (`MergedTermTFIDF`) in PySpark.

Aggregates Stage 3A Merged-Corpus TF-IDF postings by `term` using bounded
`aggregateByKey` (storing at most `top_k = 10` contributing Wikipedia articles per term)
and emits one globally ranked JSONL record per unique term:

    TF_merged(t)    = sum_d count(t, d) / sum_d total_terms(d)
    IDF(t)          = ln(N / DF(t))
    Merged_TFIDF(t) = TF_merged(t) * IDF(t)

Output JSONL schema (`/output/merged_tfidf`):
    {"term": "crispr", "count": 288, "total_terms": 66153,
     "tf": 0.004353544, "df": 1, "idf": 2.302585093,
     "tfidf": 0.010024407, "max_tfidf": 0.010024407,
     "mean_tfidf": 0.010024407, "sum_tfidf": 0.010024407,
     "top_docs": [["CRISPR", 0.010024407]]}

Output is globally sorted descending by `(-tfidf, term)`.
"""

from __future__ import annotations

import argparse
import json
import logging
import math
import os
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

_DEFAULT_NAMENODE = os.environ.get("HDFS_NAMENODE_URI", "hdfs://namenode:9000").rstrip("/")
DEFAULT_HDFS_PER_DOC_INPUT = f"{_DEFAULT_NAMENODE}/output/per_doc_tfidf"
DEFAULT_HDFS_MERGED_OUTPUT = f"{_DEFAULT_NAMENODE}/output/merged_tfidf"
DEFAULT_TOP_K = 10
DEFAULT_LOCAL_MOCK_PATH = Path(__file__).resolve().parents[1] / DEFAULT_LOCAL_MOCK_INPUT

# DocScore = (doc_id, doc_tfidf_contribution)
# Posting  = (doc_id, doc_count, total_terms, doc_tfidf, source_idf)
DocScore = Tuple[str, float]
Posting = Tuple[str, int, int, float, float]


class TermAccumulator(NamedTuple):
    """Bounded per-term accumulator used by `aggregateByKey`."""

    df: int
    global_count: int
    total_terms: int
    sum_doc_tfidf: float
    max_doc_tfidf: float
    top_docs: Tuple[DocScore, ...]
    min_source_idf: float = math.inf
    max_source_idf: float = -math.inf


class MergedRecord(NamedTuple):
    """One Stage 3B `MergedTermTFIDF` record ranked by `tfidf = tf * idf`."""

    term: str
    count: int
    total_terms: int
    tf: float
    df: int
    idf: float
    tfidf: float
    max_tfidf: float
    mean_tfidf: float
    sum_tfidf: float
    top_docs: Tuple[DocScore, ...]


ZERO_ACCUMULATOR = TermAccumulator(
    df=0,
    global_count=0,
    total_terms=0,
    sum_doc_tfidf=0.0,
    max_doc_tfidf=0.0,
    top_docs=(),
)


# ============================================================================
# 1. Pure Worker Functions (Top-level, stateless, safe for PySpark cloudpickle)
# ============================================================================


def parse_tfidf_line(raw_line: str) -> list[tuple[str, Posting]]:
    """Parse one Stage 3A JSONL line into `[(term, (doc_id, doc_count, total_terms, doc_tfidf, source_idf))]`.

    Supports both the Pooled/Merged Stage 3A schema (`doc_count`, `total_terms`, `doc_tfidf`)
    and legacy Stage 3A lines (`tf`, `idf`, `tfidf`) gracefully.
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
    raw_idf = payload.get("idf")
    raw_doc_tfidf = payload.get("doc_tfidf", payload.get("tfidf"))

    if not isinstance(raw_term, str) or not raw_term.strip():
        logger.warning("Skipping Stage 3A line with missing/empty term: %.120s", stripped)
        return []
    if not isinstance(raw_doc_id, str) or not raw_doc_id.strip():
        logger.warning("Skipping Stage 3A line with missing/empty doc_id: %.120s", stripped)
        return []
    if isinstance(raw_doc_tfidf, bool) or not isinstance(raw_doc_tfidf, (int, float)):
        logger.warning("Skipping Stage 3A line with missing/non-numeric tfidf: %.120s", stripped)
        return []
    if isinstance(raw_idf, bool) or not isinstance(raw_idf, (int, float)):
        logger.warning("Skipping Stage 3A line with missing/non-numeric idf: %.120s", stripped)
        return []

    term = raw_term.strip()
    doc_id = raw_doc_id.strip()
    doc_tfidf = float(raw_doc_tfidf)
    source_idf = float(raw_idf)

    if not math.isfinite(doc_tfidf) or doc_tfidf < 0.0:
        raise ValueError(
            f"Invalid Stage 3A tfidf={doc_tfidf!r} for term={term!r}, doc_id={doc_id!r}"
        )
    if not math.isfinite(source_idf) or source_idf < 0.0:
        raise ValueError(
            f"Invalid Stage 3A idf={source_idf!r} for term={term!r}, doc_id={doc_id!r}"
        )

    raw_doc_count = payload.get("doc_count", 1)
    raw_total_terms = payload.get("total_terms", 0)
    doc_count = int(raw_doc_count) if isinstance(raw_doc_count, int) and raw_doc_count > 0 else 1
    total_terms = int(raw_total_terms) if isinstance(raw_total_terms, int) and raw_total_terms >= 0 else 0

    return [(term, (doc_id, doc_count, total_terms, doc_tfidf, source_idf))]


def update_top_docs(
    top_docs: Tuple[DocScore, ...],
    doc_id: str,
    doc_tfidf: float,
    top_k: int = DEFAULT_TOP_K,
) -> tuple[DocScore, ...]:
    """Insert one posting into a bounded top-K list sorted by `(-doc_tfidf, doc_id)`."""
    if top_k <= 0:
        raise ValueError(f"top_k must be >= 1, got {top_k}")
    combined = top_docs + ((doc_id, float(doc_tfidf)),)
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
    """Add one document posting to a bounded per-term accumulator."""
    doc_id, doc_count, total_terms, doc_tfidf, source_idf = posting
    resolved_total = total_terms if total_terms > 0 else accumulator.total_terms
    return TermAccumulator(
        df=accumulator.df + 1,
        global_count=accumulator.global_count + doc_count,
        total_terms=resolved_total,
        sum_doc_tfidf=accumulator.sum_doc_tfidf + doc_tfidf,
        max_doc_tfidf=max(accumulator.max_doc_tfidf, doc_tfidf),
        top_docs=update_top_docs(accumulator.top_docs, doc_id, doc_tfidf, top_k),
        min_source_idf=min(accumulator.min_source_idf, source_idf),
        max_source_idf=max(accumulator.max_source_idf, source_idf),
    )


def merge_accumulators(
    accumulator_a: TermAccumulator,
    accumulator_b: TermAccumulator,
    top_k: int = DEFAULT_TOP_K,
) -> TermAccumulator:
    """Associative & commutative combiner for two `TermAccumulator` instances."""
    resolved_total = (
        accumulator_a.total_terms
        if accumulator_a.total_terms > 0
        else accumulator_b.total_terms
    )
    return TermAccumulator(
        df=accumulator_a.df + accumulator_b.df,
        global_count=accumulator_a.global_count + accumulator_b.global_count,
        total_terms=resolved_total,
        sum_doc_tfidf=accumulator_a.sum_doc_tfidf + accumulator_b.sum_doc_tfidf,
        max_doc_tfidf=max(accumulator_a.max_doc_tfidf, accumulator_b.max_doc_tfidf),
        top_docs=merge_top_docs(accumulator_a.top_docs, accumulator_b.top_docs, top_k),
        min_source_idf=min(accumulator_a.min_source_idf, accumulator_b.min_source_idf),
        max_source_idf=max(accumulator_a.max_source_idf, accumulator_b.max_source_idf),
    )


def finalize_term(
    term: str,
    accumulator: TermAccumulator,
    num_docs: int,
) -> MergedRecord:
    """Finalize one term into a `MergedRecord` implementing `Merged_TFIDF = Merged_TF * IDF`."""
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
    if accumulator.total_terms > 0:
        merged_tf = float(accumulator.global_count) / float(accumulator.total_terms)
        merged_tfidf = merged_tf * idf
    else:
        # Fallback for legacy Stage 3A lines without `total_terms`
        merged_tf = 0.0
        merged_tfidf = accumulator.sum_doc_tfidf

    mean_doc_tfidf = accumulator.sum_doc_tfidf / float(accumulator.df)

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
        count=accumulator.global_count,
        total_terms=accumulator.total_terms,
        tf=merged_tf,
        df=accumulator.df,
        idf=idf,
        tfidf=merged_tfidf,
        max_tfidf=accumulator.max_doc_tfidf,
        mean_tfidf=mean_doc_tfidf,
        sum_tfidf=merged_tfidf,
        top_docs=accumulator.top_docs,
    )


def format_merged_json_line(record: MergedRecord) -> str:
    """Serialize a `MergedRecord` into one Stage 3B JSONL line (full float64 precision)."""
    payload = {
        "term": record.term,
        "count": record.count,
        "total_terms": record.total_terms,
        "tf": record.tf,
        "df": record.df,
        "idf": record.idf,
        "tfidf": record.tfidf,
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
    """Read Stage 3A JSONL and emit `(term, posting)` tuples."""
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
    """Build the bounded `aggregateByKey` DAG and return `(merged_rdd, n_broadcast)`."""
    if top_k <= 0:
        raise ValueError(f"top_k must be >= 1, got {top_k}")

    n_broadcast = sc.broadcast(int(num_docs))
    bcast_ref = n_broadcast
    seq_func = partial(accumulate_posting, top_k=top_k)
    comb_func = partial(merge_accumulators, top_k=top_k)

    accumulator_rdd = postings_rdd.aggregateByKey(
        ZERO_ACCUMULATOR,
        seq_func,
        comb_func,
        numPartitions=num_partitions,
    )
    merged_rdd = accumulator_rdd.map(
        lambda item: finalize_term(item[0], item[1], bcast_ref.value)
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
    """Log the highest-signal merged terms ranked by `tfidf = Merged_TF * IDF`."""
    if top_n <= 0 or not records:
        return
    logger.info("Top %d terms ranked by Merged TF-IDF (Merged_TF * IDF):", min(top_n, len(records)))
    for rank, record in enumerate(records[:top_n], start=1):
        top_doc_id, top_doc_score = record.top_docs[0] if record.top_docs else ("", 0.0)
        logger.info(
            "  #%02d | term=%-18s | count=%5d | df=%4d | tf=%.6f | idf=%.6f | "
            "merged_tfidf=%.6f | top=%s(%.6f)",
            rank,
            record.term,
            record.count,
            record.df,
            record.tf,
            record.idf,
            record.tfidf,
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
    """Execute the Stage 3B Global Merged TF-IDF job on Apache Spark."""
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
        target_partitions = num_partitions or max(sc.defaultParallelism * 2, 2)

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
                key=lambda record: (-record.tfidf, record.term),
            )
            log_top_terms(list(top_records), log_top)

        if resolved_output:
            if overwrite:
                delete_output_path_if_exists(sc, resolved_output)
            sorted_rdd = merged_rdd.sortBy(
                lambda record: (-record.tfidf, record.term),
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

    Returns `(num_docs, merged_records)` sorted descending by `(-tfidf, term)`.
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

    term_partitions: list[list[tuple[str, Posting]]] = [
        [] for _ in range(partition_count)
    ]
    for term, posting in postings:
        bucket = sum(term.encode("utf-8")) % partition_count
        term_partitions[bucket].append((term, posting))

    local_accumulators: list[dict[str, TermAccumulator]] = []
    for partition in term_partitions:
        accumulators: dict[str, TermAccumulator] = {}
        for term, posting in partition:
            accumulator = accumulators.get(term, ZERO_ACCUMULATOR)
            accumulators[term] = accumulate_posting(accumulator, posting, top_k)
        local_accumulators.append(accumulators)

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
    records.sort(key=lambda record: (-record.tfidf, record.term))
    return num_docs, records


# ============================================================================
# 4. Built-in Self-Test
# ============================================================================


def run_self_test() -> None:
    """Verify Stage 3B Pooled/Merged TF-IDF against N=2 Toy Corpus and mock_clean_10.jsonl."""
    toy_clean_lines = [
        '{"doc_id": "DocA", "url": "https://en.wikipedia.org/wiki/DocA", "total_terms": 4, "tokens": ["spark", "mapreduce", "spark", "hdfs"]}',
        '{"doc_id": "DocB", "url": "https://en.wikipedia.org/wiki/DocB", "total_terms": 3, "tokens": ["mapreduce", "hdfs", "hadoop"]}',
    ]
    _n_toy, toy_stage3a_records = simulate_tfidf_pipeline_in_memory(toy_clean_lines, num_simulated_partitions=2)
    toy_stage3a_lines = [format_tfidf_json_line(r) for r in toy_stage3a_records]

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

    spark_rec = by_term["spark"]
    assert spark_rec.count == 2 and spark_rec.total_terms == 7 and spark_rec.df == 1
    assert abs(spark_rec.tf - (2.0 / 7.0)) < 1e-15
    assert abs(spark_rec.idf - ln2) < 1e-15
    assert abs(spark_rec.tfidf - ((2.0 / 7.0) * ln2)) < 1e-15
    assert spark_rec.top_docs == (("DocA", (2.0 / 7.0) * ln2),)

    hadoop_rec = by_term["hadoop"]
    assert hadoop_rec.count == 1 and hadoop_rec.total_terms == 7 and hadoop_rec.df == 1
    assert abs(hadoop_rec.tf - (1.0 / 7.0)) < 1e-15
    assert abs(hadoop_rec.tfidf - ((1.0 / 7.0) * ln2)) < 1e-15

    for ubiquitous in ("hdfs", "mapreduce"):
        rec = by_term[ubiquitous]
        assert rec.count == 2 and rec.df == 2 and rec.idf == 0.0 and rec.tfidf == 0.0

    logger.info("Toy Corpus (N=2, L=7) Stage 3B Merged TF-IDF check: PASSED")

    if not DEFAULT_LOCAL_MOCK_PATH.exists():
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
    assert n_mock == 10 and len(merged_records) == vocab_size
    assert abs(sum(r.tf for r in merged_records) - 1.0) < 1e-12

    for record in merged_records:
        assert abs(record.tfidf - (record.tf * record.idf)) < 1e-15
        assert abs(record.tfidf - record.sum_tfidf) < 1e-15
        assert len(record.top_docs) <= 10

    logger.info(
        "mock_clean_10.jsonl Stage 3B Merged TF-IDF check: PASSED | N=%d | |V|=%d | Sum(TF)=1.0",
        n_mock,
        vocab_size,
    )
    log_top_terms(merged_records, 10)


# ============================================================================
# 5. CLI Entrypoint (`spark-submit` & `python -m spark_jobs.merge_tfidf`)
# ============================================================================


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Stage 3B: Build globally sorted MergedTermTFIDF index (`Merged_TF * IDF`)."
    )
    parser.add_argument(
        "--input",
        type=str,
        default=None,
        help=f"Stage 3A JSONL path (defaults to {DEFAULT_HDFS_PER_DOC_INPUT} in Spark mode).",
    )
    parser.add_argument(
        "--output",
        type=str,
        default=None,
        help=f"Stage 3B output path (defaults to {DEFAULT_HDFS_MERGED_OUTPUT} for HDFS input).",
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
        help="Number of RDD partitions (Spark) or simulated partitions (local).",
    )
    parser.add_argument(
        "--top-k",
        type=int,
        default=DEFAULT_TOP_K,
        help="Number of top contributing Wikipedia pages stored per term in top_docs (default: 10).",
    )
    parser.add_argument(
        "--top",
        type=int,
        default=10,
        help="Log top-K merged terms ranked by Merged TF-IDF (0 to disable).",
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
        help="Run the built-in Stage 3B Merged TF-IDF checks.",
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
            "Run on the Spark Master node via:\n"
            "  /opt/spark/bin/spark-submit --master spark://master-node:7077 "
            "spark_jobs/merge_tfidf.py --input hdfs://master-node:9000/output/per_doc_tfidf "
            "--output hdfs://master-node:9000/output/merged_tfidf --overwrite"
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
                num_simulated_partitions=args.partitions or 4,
            )
            raw_lines = [format_tfidf_json_line(record) for record in stage3a_records]

        num_docs, records = simulate_merge_pipeline_in_memory(
            raw_lines,
            num_simulated_partitions=args.partitions or 4,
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
