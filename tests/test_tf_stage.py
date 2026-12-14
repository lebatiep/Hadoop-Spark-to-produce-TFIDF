"""Unit tests for Task T10 (`spark_jobs/tf_stage.py`) — Pooled/Merged-Document TF.

Covers:
1. Stage 2 CleanDocument JSONL parsing, malformed-line resilience, and empty-doc filtering.
2. Deterministic `doc_id` deduplication across partitions (`keep_first_doc`).
3. Wikipedia titles with commas/special characters.
4. Exact numerical match against Section 5 (N=2, L_total=7 Pooled Toy Walkthrough) of `docs/data_contract.md`.
5. Partition invariance & global probability-simplex invariant (sum_{t in V} TF_merged(t) == 1.0)
   across all 66,153 tokens and 13,476 unique terms of `mock_clean_10.jsonl`.
6. Optional live PySpark `local[2]` RDD test when running inside Spark / Ubuntu environment.
"""

from __future__ import annotations

import json
import unittest
from pathlib import Path

from spark_jobs.tf_stage import (
    build_tf_record,
    combine_term_counts,
    compute_corpus_stats,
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
    """Tests pure Mapper, Combiner, Pooled TF normalization, and JSONL serialization."""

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

    def test_emit_and_combine_pooled_term_counts(self) -> None:
        emitted_a = dict(emit_term_occurrences(("DocA", ["spark", "hdfs", "spark"])))
        emitted_b = dict(emit_term_occurrences(("DocB", ["hdfs", "hadoop"])))
        self.assertEqual(emitted_a, {"spark": 2, "hdfs": 1})
        self.assertEqual(emitted_b, {"hdfs": 1, "hadoop": 1})

        combined_hdfs = combine_term_counts(emitted_a["hdfs"], emitted_b["hdfs"])
        self.assertEqual(combined_hdfs, 2)

        rec = build_tf_record(("spark", emitted_a["spark"]), total_corpus_terms=5)
        self.assertEqual(rec[:3], ("spark", 2, 5))
        self.assertAlmostEqual(rec[3], 2.0 / 5.0, places=15)

    def test_data_contract_toy_walkthrough_n2_pooled_l7(self) -> None:
        toy_lines = [
            '{"doc_id": "DocA", "url": "https://en.wikipedia.org/wiki/DocA", "total_terms": 4, "tokens": ["spark", "mapreduce", "spark", "hdfs"]}',
            '{"doc_id": "DocB", "url": "https://en.wikipedia.org/wiki/DocB", "total_terms": 3, "tokens": ["mapreduce", "hdfs", "hadoop"]}',
            # Duplicate doc_id must be deduplicated before pooling tokens
            '{"doc_id": "DocA", "url": "https://en.wikipedia.org/wiki/DocA", "total_terms": 2, "tokens": ["noise", "noise"]}',
        ]
        records = simulate_tf_pipeline_in_memory(toy_lines, num_simulated_partitions=2)
        by_term = {r[0]: r for r in records}

        self.assertEqual(len(by_term), 4)
        self.assertEqual(by_term["spark"][:3], ("spark", 2, 7))
        self.assertAlmostEqual(by_term["spark"][3], 2.0 / 7.0, places=15)
        self.assertEqual(by_term["mapreduce"][:3], ("mapreduce", 2, 7))
        self.assertAlmostEqual(by_term["mapreduce"][3], 2.0 / 7.0, places=15)
        self.assertEqual(by_term["hdfs"][:3], ("hdfs", 2, 7))
        self.assertAlmostEqual(by_term["hdfs"][3], 2.0 / 7.0, places=15)
        self.assertEqual(by_term["hadoop"][:3], ("hadoop", 1, 7))
        self.assertAlmostEqual(by_term["hadoop"][3], 1.0 / 7.0, places=15)

        sample_json = json.loads(format_tf_json_line(by_term["spark"]))
        self.assertEqual(sample_json["term"], "spark")
        self.assertEqual(sample_json["count"], 2)
        self.assertEqual(sample_json["total_terms"], 7)
        self.assertAlmostEqual(sample_json["tf"], 2.0 / 7.0, places=15)

    def test_mock_clean_10_partition_invariance_and_global_simplex_sum(self) -> None:
        self.assertTrue(MOCK_10_PATH.exists(), f"Missing {MOCK_10_PATH}")
        raw_lines = MOCK_10_PATH.read_text(encoding="utf-8").splitlines()

        records_1p = simulate_tf_pipeline_in_memory(raw_lines, num_simulated_partitions=1)
        records_4p = simulate_tf_pipeline_in_memory(raw_lines, num_simulated_partitions=4)

        # Partition count must never change Pooled TF output
        self.assertEqual(records_1p, records_4p)
        self.assertEqual(len(records_4p), 13476)

        total_count_sum = sum(rec[1] for rec in records_4p)
        total_tf_sum = sum(rec[3] for rec in records_4p)
        expected_corpus_terms = records_4p[0][2]

        self.assertEqual(expected_corpus_terms, 66153)
        self.assertEqual(total_count_sum, expected_corpus_terms)
        self.assertAlmostEqual(total_tf_sum, 1.0, places=12)


@unittest.skipUnless(HAS_PYSPARK, "PySpark not installed in host Python; runs inside Spark/Ubuntu env")
class TestTFStagePySparkExecution(unittest.TestCase):
    """End-to-end PySpark local[2] RDD execution test when PySpark is available."""

    def test_pyspark_rdd_matches_simulator_on_mock_10(self) -> None:
        spark = create_spark_session(app_name="TestTFStagePooled", master="local[2]")
        try:
            sc = spark.sparkContext
            dedup_rdd = load_deduplicated_docs_rdd(sc, str(MOCK_10_PATH), num_partitions=3).cache()
            _num_docs, total_corpus_terms = compute_corpus_stats(dedup_rdd)
            tf_records = compute_tf_rdd(
                dedup_rdd,
                total_corpus_terms=total_corpus_terms,
                num_partitions=3,
            ).collect()
            tf_records.sort(key=lambda rec: (-rec[3], rec[0]))

            raw_lines = MOCK_10_PATH.read_text(encoding="utf-8").splitlines()
            expected = simulate_tf_pipeline_in_memory(raw_lines, num_simulated_partitions=3)

            self.assertEqual(len(tf_records), len(expected))
            for actual_rec, expected_rec in zip(tf_records, expected):
                self.assertEqual(actual_rec[:3], expected_rec[:3])
                self.assertAlmostEqual(actual_rec[3], expected_rec[3], places=15)
        finally:
            spark.stop()


if __name__ == "__main__":
    unittest.main()
