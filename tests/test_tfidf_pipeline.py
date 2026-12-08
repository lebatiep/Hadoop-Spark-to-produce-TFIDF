"""Unit tests for Task T15 (`spark_jobs/tfidf_pipeline.py`).

Covers:
1. Exact Stage 3A JSONL & floating-point match against Section 5 (N=2 Toy Walkthrough)
   of `docs/data_contract.md` (including retention of ubiquitous `IDF == 0.0` terms).
2. Edge cases: single-document corpus (`N == 1`), empty corpus (`N == 0`), and invalid DF inputs.
3. Partition invariance (`1` partition vs `5` partitions) on `data/mock/mock_clean_10.jsonl`.
4. Full-corpus numerical consistency (`max_abs_diff < 1e-12`, far stricter than `< 1e-6`)
   against an independent single-threaded Python reference implementation across all
   23,477 `(term, doc_id)` records of `mock_clean_10.jsonl`.
5. Live PySpark `local[2]` DAG execution test when running inside the Spark Docker container.
"""

from __future__ import annotations

import json
import math
import unittest
from collections import Counter, defaultdict
from pathlib import Path

from spark_jobs.tf_stage import create_spark_session, load_deduplicated_docs_rdd
from spark_jobs.tfidf_pipeline import (
    TFIDFRecord,
    compute_idf_from_df,
    compute_tfidf_dag,
    format_tfidf_json_line,
    recommend_num_partitions,
    simulate_tfidf_pipeline_in_memory,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
MOCK_10_PATH = REPO_ROOT / "data" / "mock" / "mock_clean_10.jsonl"

try:
    import pyspark  # noqa: F401

    HAS_PYSPARK = True
except ImportError:
    HAS_PYSPARK = False


def reference_serial_tfidf(raw_lines: list[str]) -> dict[tuple[str, str], tuple[float, float, float]]:
    """Independent single-threaded reference oracle implementing Section 4 of docs/data_contract.md."""
    docs: dict[str, list[str]] = {}
    for line in raw_lines:
        stripped = line.strip()
        if not stripped:
            continue
        obj = json.loads(stripped)
        doc_id = obj["doc_id"].strip()
        tokens = [t for t in obj["tokens"] if isinstance(t, str) and t]
        if doc_id and tokens and doc_id not in docs:
            docs[doc_id] = tokens

    num_docs = len(docs)
    if num_docs == 0:
        return {}

    df_counter: dict[str, int] = defaultdict(int)
    per_doc_counts: dict[str, tuple[int, Counter[str]]] = {}
    for doc_id, tokens in docs.items():
        counts = Counter(tokens)
        per_doc_counts[doc_id] = (len(tokens), counts)
        for unique_term in counts:
            df_counter[unique_term] += 1

    oracle: dict[tuple[str, str], tuple[float, float, float]] = {}
    for doc_id, (total_terms, counts) in per_doc_counts.items():
        for term, cnt in counts.items():
            tf_val = float(cnt) / float(total_terms)
            idf_val = math.log(float(num_docs) / float(df_counter[term]))
            oracle[(term, doc_id)] = (tf_val, idf_val, tf_val * idf_val)
    return oracle


class TestTFIDFPipelinePureAndConsistency(unittest.TestCase):
    """Tests Stage 3A TF-IDF equations, edge cases, and < 1e-12 serial consistency."""

    def test_data_contract_toy_walkthrough_n2(self) -> None:
        toy_lines = [
            '{"doc_id": "DocA", "url": "https://en.wikipedia.org/wiki/DocA", "total_terms": 4, "tokens": ["spark", "mapreduce", "spark", "hdfs"]}',
            '{"doc_id": "DocB", "url": "https://en.wikipedia.org/wiki/DocB", "total_terms": 3, "tokens": ["mapreduce", "hdfs", "hadoop"]}',
        ]
        num_docs, records = simulate_tfidf_pipeline_in_memory(toy_lines, num_simulated_partitions=3)
        self.assertEqual(num_docs, 2)
        self.assertEqual(len(records), 6)

        by_key = {(rec[0], rec[1]): rec for rec in records}
        ln2 = math.log(2.0)

        self.assertAlmostEqual(by_key[("spark", "DocA")][4], 0.5 * ln2, places=15)
        self.assertAlmostEqual(by_key[("hadoop", "DocB")][4], (1.0 / 3.0) * ln2, places=15)
        # Ubiquitous terms (DF == N == 2) must be preserved with IDF=0.0 and TFIDF=0.0
        self.assertEqual(by_key[("mapreduce", "DocA")][3:], (0.0, 0.0))
        self.assertEqual(by_key[("mapreduce", "DocB")][3:], (0.0, 0.0))
        self.assertEqual(by_key[("hdfs", "DocA")][3:], (0.0, 0.0))
        self.assertEqual(by_key[("hdfs", "DocB")][3:], (0.0, 0.0))

        parsed_json = json.loads(format_tfidf_json_line(by_key[("spark", "DocA")]))
        self.assertEqual(set(parsed_json.keys()), {"term", "doc_id", "tf", "idf", "tfidf"})
        self.assertEqual(parsed_json["term"], "spark")
        self.assertEqual(parsed_json["doc_id"], "DocA")
        self.assertAlmostEqual(parsed_json["tfidf"], 0.34657359027997264, places=15)

    def test_edge_cases_single_doc_empty_and_invalid_df(self) -> None:
        # Empty corpus (N == 0)
        n_empty, rec_empty = simulate_tfidf_pipeline_in_memory(["", "   "])
        self.assertEqual(n_empty, 0)
        self.assertEqual(rec_empty, [])

        # Single-document corpus (N == 1 -> all DF == 1 -> all IDF == 0.0)
        single_line = [
            '{"doc_id": "OnlyDoc", "url": "https://en.wikipedia.org/wiki/OnlyDoc", "total_terms": 3, "tokens": ["alpha", "beta", "alpha"]}'
        ]
        n_single, rec_single = simulate_tfidf_pipeline_in_memory(single_line, num_simulated_partitions=2)
        self.assertEqual(n_single, 1)
        self.assertEqual(len(rec_single), 2)
        for _term, _doc, _tf, idf_val, tfidf_val in rec_single:
            self.assertEqual(idf_val, 0.0)
            self.assertEqual(tfidf_val, 0.0)

        with self.assertRaises(ValueError):
            compute_idf_from_df(0, 1)
        with self.assertRaises(ValueError):
            compute_idf_from_df(5, 0)

    def test_recommend_num_partitions_worker_core_tuning(self) -> None:
        # Default 3-worker x 1-core cluster -> 6 partitions (2x total cores)
        self.assertEqual(recommend_num_partitions(default_parallelism=3), 6)
        # Scale-out table: 2, 4, 6, 8 cores -> 4, 8, 12, 16 partitions
        self.assertEqual(recommend_num_partitions(default_parallelism=2), 4)
        self.assertEqual(recommend_num_partitions(default_parallelism=4), 8)
        self.assertEqual(recommend_num_partitions(default_parallelism=6), 12)
        self.assertEqual(recommend_num_partitions(default_parallelism=8), 16)
        # Explicit CLI --partitions override takes precedence
        self.assertEqual(recommend_num_partitions(default_parallelism=3, requested_partitions=9), 9)
        with self.assertRaises(ValueError):
            recommend_num_partitions(default_parallelism=3, requested_partitions=0)

    def test_mock_clean_10_matches_serial_oracle_within_1e_12(self) -> None:
        self.assertTrue(MOCK_10_PATH.exists(), f"Missing {MOCK_10_PATH}")
        raw_lines = MOCK_10_PATH.read_text(encoding="utf-8").splitlines()

        n_1p, records_1p = simulate_tfidf_pipeline_in_memory(raw_lines, num_simulated_partitions=1)
        n_5p, records_5p = simulate_tfidf_pipeline_in_memory(raw_lines, num_simulated_partitions=5)

        self.assertEqual(n_1p, 10)
        self.assertEqual(n_5p, 10)
        self.assertEqual(records_1p, records_5p)

        oracle = reference_serial_tfidf(raw_lines)
        actual_map = {(r[0], r[1]): (r[2], r[3], r[4]) for r in records_5p}

        # Exact key-set equality across all 23,477 (term, doc_id) pairs
        self.assertEqual(set(actual_map.keys()), set(oracle.keys()))

        max_diff = 0.0
        for key, (exp_tf, exp_idf, exp_tfidf) in oracle.items():
            act_tf, act_idf, act_tfidf = actual_map[key]
            max_diff = max(
                max_diff,
                abs(act_tf - exp_tf),
                abs(act_idf - exp_idf),
                abs(act_tfidf - exp_tfidf),
            )
        self.assertLess(max_diff, 1e-12, f"Max numerical drift {max_diff} exceeded 1e-12")


@unittest.skipUnless(HAS_PYSPARK, "PySpark not installed in host Python; runs inside Spark container")
class TestTFIDFPipelinePySparkExecution(unittest.TestCase):
    """End-to-end PySpark local[2] DAG test verifying Broadcast + Cache + Co-partitioned Join."""

    def test_pyspark_dag_matches_serial_oracle_on_mock_10(self) -> None:
        spark = create_spark_session(app_name="TestTFIDFPipeline", master="local[2]")
        dedup_rdd = None
        term_tf_rdd = None
        n_bcast = None
        try:
            sc = spark.sparkContext
            dedup_rdd = load_deduplicated_docs_rdd(sc, str(MOCK_10_PATH), num_partitions=3).cache()
            num_docs = int(dedup_rdd.count())
            tfidf_rdd, term_tf_rdd, n_bcast = compute_tfidf_dag(
                sc=sc,
                dedup_docs_rdd=dedup_rdd,
                num_docs=num_docs,
                num_partitions=3,
            )
            spark_records: list[TFIDFRecord] = tfidf_rdd.collect()

            raw_lines = MOCK_10_PATH.read_text(encoding="utf-8").splitlines()
            oracle = reference_serial_tfidf(raw_lines)
            spark_map = {(r[0], r[1]): (r[2], r[3], r[4]) for r in spark_records}

            self.assertEqual(set(spark_map.keys()), set(oracle.keys()))
            for key, (_exp_tf, _exp_idf, exp_tfidf) in oracle.items():
                self.assertLess(abs(spark_map[key][2] - exp_tfidf), 1e-12)
        finally:
            if term_tf_rdd is not None:
                term_tf_rdd.unpersist()
            if dedup_rdd is not None:
                dedup_rdd.unpersist()
            if n_bcast is not None:
                n_bcast.unpersist()
            spark.stop()


if __name__ == "__main__":
    unittest.main()
