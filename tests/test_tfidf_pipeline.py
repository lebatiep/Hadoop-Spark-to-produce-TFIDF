"""Unit tests for Task T15 (`spark_jobs/tfidf_pipeline.py`) — Pooled/Merged TF × Corpus IDF.

Covers:
1. Exact Stage 3A JSONL & floating-point match against Section 5 (N=2, L_total=7 Pooled Toy
   Walkthrough) of `docs/data_contract.md` (including retention of ubiquitous `IDF == 0.0` terms).
2. Edge cases: single-document corpus (`N == 1`), empty corpus (`N == 0`), and invalid DF inputs.
3. Partition invariance (`1` partition vs `5` partitions) on `data/mock/mock_clean_10.jsonl`.
4. Full-corpus numerical consistency (`max_abs_diff < 1e-12`) against an independent single-threaded
   Python reference oracle across all 23,477 `(term, doc_id)` postings and 13,476 unique vocabulary
   terms of `mock_clean_10.jsonl`, plus exact additive identity `sum_d doc_tfidf(t, d) == tfidf(t)`.
5. Live PySpark `local[2]` DAG execution test when PySpark is available.
"""

from __future__ import annotations

import json
import math
import unittest
from collections import Counter, defaultdict
from pathlib import Path

from spark_jobs.tf_stage import compute_corpus_stats, create_spark_session, load_deduplicated_docs_rdd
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


def reference_serial_pooled_tfidf(
    raw_lines: list[str],
) -> dict[tuple[str, str], tuple[int, int, int, float, int, float, float, float]]:
    """Independent single-threaded reference oracle implementing Section 4 of docs/data_contract.md.

    Returns mapping `(term, doc_id) -> (doc_count, global_count, total_terms, merged_tf, df, idf, merged_tfidf, doc_tfidf)`.
    """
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

    total_corpus_terms = sum(len(tokens) for tokens in docs.values())
    df_counter: dict[str, int] = defaultdict(int)
    global_counts: dict[str, int] = defaultdict(int)
    per_doc_counts: dict[str, Counter[str]] = {}

    for doc_id, tokens in docs.items():
        counts = Counter(tokens)
        per_doc_counts[doc_id] = counts
        for term, cnt in counts.items():
            df_counter[term] += 1
            global_counts[term] += cnt

    oracle: dict[tuple[str, str], tuple[int, int, int, float, int, float, float, float]] = {}
    for doc_id, counts in per_doc_counts.items():
        for term, doc_cnt in counts.items():
            g_cnt = global_counts[term]
            df_val = df_counter[term]
            merged_tf = float(g_cnt) / float(total_corpus_terms)
            idf_val = math.log(float(num_docs) / float(df_val))
            merged_tfidf = merged_tf * idf_val
            doc_tfidf = (float(doc_cnt) / float(total_corpus_terms)) * idf_val
            oracle[(term, doc_id)] = (
                doc_cnt,
                g_cnt,
                total_corpus_terms,
                merged_tf,
                df_val,
                idf_val,
                merged_tfidf,
                doc_tfidf,
            )
    return oracle


class TestTFIDFPipelinePureAndConsistency(unittest.TestCase):
    """Tests Pooled/Merged Stage 3A TF-IDF equations, edge cases, and < 1e-12 serial consistency."""

    def test_data_contract_toy_walkthrough_n2_pooled_l7(self) -> None:
        toy_lines = [
            '{"doc_id": "DocA", "url": "https://en.wikipedia.org/wiki/DocA", "total_terms": 4, "tokens": ["spark", "mapreduce", "spark", "hdfs"]}',
            '{"doc_id": "DocB", "url": "https://en.wikipedia.org/wiki/DocB", "total_terms": 3, "tokens": ["mapreduce", "hdfs", "hadoop"]}',
        ]
        num_docs, records = simulate_tfidf_pipeline_in_memory(toy_lines, num_simulated_partitions=3)
        self.assertEqual(num_docs, 2)
        self.assertEqual(len(records), 6)

        by_key = {(rec[0], rec[1]): rec for rec in records}
        ln2 = math.log(2.0)

        # spark: global_count=2, L=7, merged_tf=2/7, df=1, idf=ln(2), merged_tfidf=(2/7)*ln(2)
        self.assertAlmostEqual(by_key[("spark", "DocA")][5], 2.0 / 7.0, places=15)
        self.assertAlmostEqual(by_key[("spark", "DocA")][8], (2.0 / 7.0) * ln2, places=15)
        self.assertAlmostEqual(by_key[("spark", "DocA")][9], (2.0 / 7.0) * ln2, places=15)

        # hadoop: global_count=1, L=7, merged_tf=1/7, df=1, idf=ln(2), merged_tfidf=(1/7)*ln(2)
        self.assertAlmostEqual(by_key[("hadoop", "DocB")][5], 1.0 / 7.0, places=15)
        self.assertAlmostEqual(by_key[("hadoop", "DocB")][8], (1.0 / 7.0) * ln2, places=15)
        self.assertAlmostEqual(by_key[("hadoop", "DocB")][9], (1.0 / 7.0) * ln2, places=15)

        # Ubiquitous terms (DF == N == 2) must be preserved with IDF=0.0 and Merged_TFIDF=0.0
        for ub_key in [("mapreduce", "DocA"), ("mapreduce", "DocB"), ("hdfs", "DocA"), ("hdfs", "DocB")]:
            self.assertAlmostEqual(by_key[ub_key][5], 2.0 / 7.0, places=15)
            self.assertEqual(by_key[ub_key][7:], (0.0, 0.0, 0.0))

        parsed_json = json.loads(format_tfidf_json_line(by_key[("spark", "DocA")]))
        self.assertEqual(
            set(parsed_json.keys()),
            {"term", "doc_id", "doc_count", "count", "total_terms", "tf", "df", "idf", "tfidf", "doc_tfidf"},
        )
        self.assertEqual(parsed_json["term"], "spark")
        self.assertEqual(parsed_json["doc_id"], "DocA")
        self.assertEqual(parsed_json["count"], 2)
        self.assertEqual(parsed_json["total_terms"], 7)
        self.assertAlmostEqual(parsed_json["tfidf"], (2.0 / 7.0) * ln2, places=15)

    def test_edge_cases_single_doc_empty_and_invalid_df(self) -> None:
        n_empty, rec_empty = simulate_tfidf_pipeline_in_memory(["", "   "])
        self.assertEqual(n_empty, 0)
        self.assertEqual(rec_empty, [])

        single_line = [
            '{"doc_id": "OnlyDoc", "url": "https://en.wikipedia.org/wiki/OnlyDoc", "total_terms": 3, "tokens": ["alpha", "beta", "alpha"]}'
        ]
        n_single, rec_single = simulate_tfidf_pipeline_in_memory(single_line, num_simulated_partitions=2)
        self.assertEqual(n_single, 1)
        self.assertEqual(len(rec_single), 2)
        for rec in rec_single:
            self.assertEqual(rec[7], 0.0)  # idf
            self.assertEqual(rec[8], 0.0)  # merged_tfidf
            self.assertEqual(rec[9], 0.0)  # doc_tfidf

        with self.assertRaises(ValueError):
            compute_idf_from_df(0, 1)
        with self.assertRaises(ValueError):
            compute_idf_from_df(5, 0)

    def test_recommend_num_partitions_worker_core_tuning(self) -> None:
        self.assertEqual(recommend_num_partitions(default_parallelism=3), 6)
        self.assertEqual(recommend_num_partitions(default_parallelism=2), 4)
        self.assertEqual(recommend_num_partitions(default_parallelism=4), 8)
        self.assertEqual(recommend_num_partitions(default_parallelism=6), 12)
        self.assertEqual(recommend_num_partitions(default_parallelism=8), 16)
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

        oracle = reference_serial_pooled_tfidf(raw_lines)
        actual_map = {(r[0], r[1]): r[2:] for r in records_5p}

        self.assertEqual(set(actual_map.keys()), set(oracle.keys()))

        max_diff = 0.0
        doc_tfidf_sums: dict[str, float] = defaultdict(float)
        term_merged_tfidf: dict[str, float] = {}

        for (term, doc_id), exp_vals in oracle.items():
            act_vals = actual_map[(term, doc_id)]
            self.assertEqual(act_vals[:3], exp_vals[:3])  # (doc_count, global_count, total_terms)
            self.assertEqual(act_vals[4], exp_vals[4])    # df
            max_diff = max(
                max_diff,
                abs(act_vals[3] - exp_vals[3]),  # merged_tf
                abs(act_vals[5] - exp_vals[5]),  # idf
                abs(act_vals[6] - exp_vals[6]),  # merged_tfidf
                abs(act_vals[7] - exp_vals[7]),  # doc_tfidf
            )
            doc_tfidf_sums[term] += act_vals[7]
            term_merged_tfidf[term] = act_vals[6]

        self.assertLess(max_diff, 1e-12, f"Max numerical drift {max_diff} exceeded 1e-12")
        self.assertEqual(len(term_merged_tfidf), 13476)
        for term, m_tfidf in term_merged_tfidf.items():
            self.assertLess(abs(doc_tfidf_sums[term] - m_tfidf), 1e-12)


@unittest.skipUnless(HAS_PYSPARK, "PySpark not installed in host Python; runs inside Spark/Ubuntu env")
class TestTFIDFPipelinePySparkExecution(unittest.TestCase):
    """End-to-end PySpark local[2] DAG test verifying Broadcast + Cache + Co-partitioned Join."""

    def test_pyspark_dag_matches_serial_oracle_on_mock_10(self) -> None:
        spark = create_spark_session(app_name="TestTFIDFPipelinePooled", master="local[2]")
        dedup_rdd = None
        cached_postings_rdd = None
        stats_bcast = None
        try:
            sc = spark.sparkContext
            dedup_rdd = load_deduplicated_docs_rdd(sc, str(MOCK_10_PATH), num_partitions=3).cache()
            num_docs, total_corpus_terms = compute_corpus_stats(dedup_rdd)
            tfidf_rdd, cached_postings_rdd, stats_bcast = compute_tfidf_dag(
                sc=sc,
                dedup_docs_rdd=dedup_rdd,
                num_docs=num_docs,
                total_corpus_terms=total_corpus_terms,
                num_partitions=3,
            )
            spark_records: list[TFIDFRecord] = tfidf_rdd.collect()

            raw_lines = MOCK_10_PATH.read_text(encoding="utf-8").splitlines()
            oracle = reference_serial_pooled_tfidf(raw_lines)
            spark_map = {(r[0], r[1]): r[2:] for r in spark_records}

            self.assertEqual(set(spark_map.keys()), set(oracle.keys()))
            for key, exp_vals in oracle.items():
                self.assertLess(abs(spark_map[key][6] - exp_vals[6]), 1e-12)
        finally:
            if cached_postings_rdd is not None:
                cached_postings_rdd.unpersist()
            if dedup_rdd is not None:
                dedup_rdd.unpersist()
            if stats_bcast is not None:
                stats_bcast.unpersist()
            spark.stop()


if __name__ == "__main__":
    unittest.main()
