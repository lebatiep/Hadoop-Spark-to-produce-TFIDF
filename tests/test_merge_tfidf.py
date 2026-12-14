"""Unit tests for Stage 3B (`spark_jobs/merge_tfidf.py`) & CLI/Web handoff.

Verifies:
1. Pooled/Merged Stage 3B output matches Section 5 (N=2, L_total=7) of `docs/data_contract.md`.
2. Bounded Top-K accumulator retains at most `top_k` Wikipedia pages per term and preserves
   global `sum_{t in V} TF_merged(t) == 1.0` and `tfidf == tf * idf` across `mock_clean_10.jsonl`.
3. Seamless integration between `merge_tfidf.py` JSONL output, `app.search_cli`, and `app.web_app`.
"""

from __future__ import annotations

import math
import tempfile
import unittest
from pathlib import Path
from string import Template

from app.search_cli import load_index, rank_pages, rank_terms, term_score, term_tf
from app.web_app import HERE, render
from spark_jobs.merge_tfidf import (
    format_merged_json_line,
    simulate_merge_pipeline_in_memory,
)
from spark_jobs.tfidf_pipeline import (
    format_tfidf_json_line,
    simulate_tfidf_pipeline_in_memory,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
MOCK_10_PATH = REPO_ROOT / "data" / "mock" / "mock_clean_10.jsonl"


class TestMergeTFIDFPipeline(unittest.TestCase):
    """Tests Stage 3B MergedTermTFIDF aggregation and Search CLI / Web UI integration."""

    def test_toy_corpus_n2_l7_stage3b_and_ui_handoff(self) -> None:
        toy_clean_lines = [
            '{"doc_id": "DocA", "url": "https://en.wikipedia.org/wiki/DocA", "total_terms": 4, "tokens": ["spark", "mapreduce", "spark", "hdfs"]}',
            '{"doc_id": "DocB", "url": "https://en.wikipedia.org/wiki/DocB", "total_terms": 3, "tokens": ["mapreduce", "hdfs", "hadoop"]}',
        ]
        _n3a, stage3a_records = simulate_tfidf_pipeline_in_memory(
            toy_clean_lines,
            num_simulated_partitions=2,
        )
        stage3a_lines = [format_tfidf_json_line(r) for r in stage3a_records]
        num_docs, merged_records = simulate_merge_pipeline_in_memory(
            stage3a_lines,
            num_simulated_partitions=2,
            top_k=10,
        )
        self.assertEqual(num_docs, 2)
        self.assertEqual([r.term for r in merged_records], ["spark", "hadoop", "hdfs", "mapreduce"])

        by_term = {r.term: r for r in merged_records}
        ln2 = math.log(2.0)

        self.assertAlmostEqual(by_term["spark"].tf, 2.0 / 7.0, places=15)
        self.assertAlmostEqual(by_term["spark"].tfidf, (2.0 / 7.0) * ln2, places=15)
        self.assertAlmostEqual(by_term["hadoop"].tf, 1.0 / 7.0, places=15)
        self.assertAlmostEqual(by_term["hadoop"].tfidf, (1.0 / 7.0) * ln2, places=15)
        self.assertEqual(by_term["hdfs"].tfidf, 0.0)
        self.assertEqual(by_term["mapreduce"].tfidf, 0.0)

        # Verify Search CLI and Web App consume Stage 3B Merged TF-IDF directly
        with tempfile.TemporaryDirectory() as tmp:
            part_path = Path(tmp) / "part-00000"
            part_path.write_text(
                "\n".join(format_merged_json_line(r) for r in merged_records) + "\n",
                encoding="utf-8",
            )
            index = load_index(tmp)

        ranked = rank_terms(index, 4)
        self.assertEqual([word for word, _ in ranked], ["spark", "hadoop", "hdfs", "mapreduce"])
        self.assertAlmostEqual(term_score(index["spark"]), (2.0 / 7.0) * ln2, places=15)
        self.assertAlmostEqual(term_tf(index["spark"]), 2.0 / 7.0, places=15)
        self.assertEqual(rank_pages(index, "spark", 5)[0]["doc_id"], "DocA")

        template = Template((HERE / "web_app.html").read_text(encoding="utf-8"))
        html_out = render(template, index, "spark", 5)
        self.assertIn("Merged TF-IDF", html_out)
        self.assertIn("Merged TF", html_out)
        self.assertIn("0.198042", html_out)
        self.assertIn("0.285714", html_out)

    def test_mock_clean_10_top_k_bounding_and_merged_tfidf_ranking(self) -> None:
        raw_lines = MOCK_10_PATH.read_text(encoding="utf-8").splitlines()
        _n3a, stage3a_records = simulate_tfidf_pipeline_in_memory(
            raw_lines,
            num_simulated_partitions=4,
        )
        stage3a_lines = [format_tfidf_json_line(r) for r in stage3a_records]
        num_docs, merged_records = simulate_merge_pipeline_in_memory(
            stage3a_lines,
            num_simulated_partitions=4,
            top_k=2,
        )
        self.assertEqual(num_docs, 10)
        self.assertEqual(len(merged_records), 13476)
        self.assertAlmostEqual(sum(r.tf for r in merged_records), 1.0, places=12)

        # Top-1 term under Pooled TF * IDF on mock_clean_10.jsonl is "ai" (count=549, df=2)
        self.assertEqual(merged_records[0].term, "ai")
        self.assertEqual(merged_records[0].count, 549)
        self.assertEqual(merged_records[0].df, 2)
        self.assertEqual(merged_records[1].term, "crispr")

        for rec in merged_records:
            self.assertLessEqual(len(rec.top_docs), 2)
            self.assertAlmostEqual(rec.tfidf, rec.tf * rec.idf, places=12)
            self.assertAlmostEqual(rec.sum_tfidf, rec.tfidf, places=12)


if __name__ == "__main__":
    unittest.main()
