"""Unit tests for Task T10 (`spark_jobs/tf_stage.py`).

Covers:
1. Stage 2 CleanDocument JSONL parsing, malformed-line resilience, and empty-doc filtering.
2. Deterministic `doc_id` deduplication across partitions (`keep_first_doc`).
3. Wikipedia titles with commas/special characters (fixing deepakguptancsu's split('@')/split(',') bug).
4. Exact numerical match against Section 5 (N=2 Toy Walkthrough) of `docs/data_contract.md`.
5. Partition-invariance & probability-simplex invariant (sum_t TF(t, d) == 1.0) on `mock_clean_10.jsonl`.
6. Optional live PySpark `local[2]` RDD test when running inside the Spark Docker container.
"""

from __future__ import annotations

import json
import unittest
from collections import defaultdict
from pathlib import Path

from spark_jobs.tf_stage import (
    build_tf_record,
    combine_term_counts,
    compute_tf_rdd,
    create_spark_session,
    emit_term_occurrences,
    format_tf_json_line,
    load_deduplicated_docs_rdd,
    parse_clean_doc_line,
    simulate_tf_pipeline_in_memory,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
MOCK_10_PATH = REPO_ROOT / "data" / "mock" / "mock_clean_10.jsonl"

try:
    import pyspark  # noqa: F401

    HAS_PYSPARK = True
except ImportError:
    HAS_PYSPARK = False


class TestTFStagePureFunctions(unittest.TestCase):
    """Tests pure Mapper, Map-side Combiner, and JSONL serialization functions."""

    def test_parse_clean_doc_line_handles_edge_cases(self) -> None:
        self.assertEqual(parse_clean_doc_line(""), [])
        self.assertEqual(parse_clean_doc_line("   \n"), [])
        self.assertEqual(parse_clean_doc_line("{invalid json"), [])
        self.assertEqual(
            parse_clean_doc_line('{"doc_id": "Empty", "total_terms": 0, "tokens": []}'),
            [],
        )
        self.assertEqual(
            parse_clean_doc_line('{"doc_id": "", "total_terms": 2, "tokens": ["ab", "cd"]}'),
            [],
        )

        # Commas and parentheses in Wikipedia doc_id must not break parsing or keys
        special_line = json.dumps(
            {
                "doc_id": "Berkeley,_California_(city)",
                "url": "https://en.wikipedia.org/wiki/Berkeley,_California_(city)",
                "total_terms": 3,
                "tokens": ["berkeley", "california", "berkeley"],
            }
        )
        parsed = parse_clean_doc_line(special_line)
        self.assertEqual(parsed, [("Berkeley,_California_(city)", ["berkeley", "california", "berkeley"])])

    def test_emit_and_combine_term_counts(self) -> None:
        emitted = list(emit_term_occurrences(("DocA", ["spark", "hdfs", "spark"])))
        self.assertEqual(
            emitted,
            [
                (("spark", "DocA"), (1, 3)),
                (("hdfs", "DocA"), (1, 3)),
                (("spark", "DocA"), (1, 3)),
            ],
        )
        combined_spark = combine_term_counts(emitted[0][1], emitted[2][1])
        self.assertEqual(combined_spark, (2, 3))
        rec = build_tf_record((("spark", "DocA"), combined_spark))
        self.assertEqual(rec[:4], ("spark", "DocA", 2, 3))
        self.assertAlmostEqual(rec[4], 2.0 / 3.0, places=15)

    def test_data_contract_toy_walkthrough_n2(self) -> None:
        toy_lines = [
            '{"doc_id": "DocA", "url": "https://en.wikipedia.org/wiki/DocA", "total_terms": 4, "tokens": ["spark", "mapreduce", "spark", "hdfs"]}',
            '{"doc_id": "DocB", "url": "https://en.wikipedia.org/wiki/DocB", "total_terms": 3, "tokens": ["mapreduce", "hdfs", "hadoop"]}',
            # Duplicate doc_id must be deduplicated cleanly
            '{"doc_id": "DocA", "url": "https://en.wikipedia.org/wiki/DocA", "total_terms": 2, "tokens": ["noise", "noise"]}',
        ]
        records = simulate_tf_pipeline_in_memory(toy_lines, num_simulated_partitions=2)
        by_key = {(r[0], r[1]): r for r in records}

        self.assertEqual(len(by_key), 6)
        self.assertAlmostEqual(by_key[("spark", "DocA")][4], 0.5, places=15)
        self.assertAlmostEqual(by_key[("mapreduce", "DocA")][4], 0.25, places=15)
        self.assertAlmostEqual(by_key[("hdfs", "DocA")][4], 0.25, places=15)
        self.assertAlmostEqual(by_key[("mapreduce", "DocB")][4], 1.0 / 3.0, places=15)
        self.assertAlmostEqual(by_key[("hdfs", "DocB")][4], 1.0 / 3.0, places=15)
        self.assertAlmostEqual(by_key[("hadoop", "DocB")][4], 1.0 / 3.0, places=15)

        # Verify JSONL output format matches Stage 3A-TF contract
        sample_json = json.loads(format_tf_json_line(by_key[("spark", "DocA")]))
        self.assertEqual(
            sample_json,
            {
                "term": "spark",
                "doc_id": "DocA",
                "count": 2,
                "total_terms": 4,
                "tf": 0.5,
            },
        )

    def test_mock_clean_10_partition_invariance_and_simplex_sum(self) -> None:
        self.assertTrue(MOCK_10_PATH.exists(), f"Missing {MOCK_10_PATH}")
        raw_lines = MOCK_10_PATH.read_text(encoding="utf-8").splitlines()

        records_1p = simulate_tf_pipeline_in_memory(raw_lines, num_simulated_partitions=1)
        records_4p = simulate_tf_pipeline_in_memory(raw_lines, num_simulated_partitions=4)

        # Partition count must never change TF output (associativity & commutativity of combiner)
        self.assertEqual(records_1p, records_4p)

        tf_sum_by_doc: dict[str, float] = defaultdict(float)
        count_sum_by_doc: dict[str, int] = defaultdict(int)
        expected_total_by_doc: dict[str, int] = {}

        for _term, doc_id, count, total_terms, tf_val in records_4p:
            tf_sum_by_doc[doc_id] += tf_val
            count_sum_by_doc[doc_id] += count
            expected_total_by_doc[doc_id] = total_terms

        self.assertEqual(len(tf_sum_by_doc), 10)
        for doc_id, tf_sum in tf_sum_by_doc.items():
            self.assertAlmostEqual(tf_sum, 1.0, places=12)
            self.assertEqual(count_sum_by_doc[doc_id], expected_total_by_doc[doc_id])


@unittest.skipUnless(HAS_PYSPARK, "PySpark not installed in host Python; runs inside Spark container")
class TestTFStagePySparkExecution(unittest.TestCase):
    """End-to-end PySpark local[2] RDD execution test when PySpark is available."""

    def test_pyspark_rdd_matches_simulator_on_mock_10(self) -> None:
        spark = create_spark_session(app_name="TestTFStage", master="local[2]")
        try:
            sc = spark.sparkContext
            dedup_rdd = load_deduplicated_docs_rdd(sc, str(MOCK_10_PATH), num_partitions=3)
            tf_records = compute_tf_rdd(dedup_rdd, num_partitions=3).collect()
            tf_records.sort(key=lambda rec: (-rec[4], rec[0], rec[1]))

            raw_lines = MOCK_10_PATH.read_text(encoding="utf-8").splitlines()
            expected = simulate_tf_pipeline_in_memory(raw_lines, num_simulated_partitions=3)

            self.assertEqual(len(tf_records), len(expected))
            for actual_rec, expected_rec in zip(tf_records, expected):
                self.assertEqual(actual_rec[:4], expected_rec[:4])
                self.assertAlmostEqual(actual_rec[4], expected_rec[4], places=15)
        finally:
            spark.stop()


if __name__ == "__main__":
    unittest.main()
