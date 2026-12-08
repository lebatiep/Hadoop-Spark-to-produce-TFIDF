"""Unit and integration tests for Task T18 (`pipeline/crawl_to_hdfs.py`).

Verifies:
1. Real `data/urls/urls_50.txt` dataset compatibility with 2-stage URL deduplication.
2. End-to-end mocked HTTP crawl -> redirect canonicalization -> HTML/NLP cleaning ->
   sharded Stage 2 JSONL output -> seamless ingestion by `spark_jobs.tfidf_pipeline`.
3. HDFS URI normalization (`/data/clean`, `/data/wiki_clean`, full `hdfs://...`).
4. Host Docker-to-NameNode HDFS upload command orchestration (`upload_local_shards_to_hdfs`).
"""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from crawler.distributed_crawler import load_and_dedup_urls
from pipeline.crawl_to_hdfs import (
    clean_and_dedup_raw_records,
    normalize_hdfs_uri,
    run_crawl_to_hdfs_pipeline,
    upload_local_shards_to_hdfs,
    write_clean_jsonl_shards,
)
from spark_jobs.tfidf_pipeline import simulate_tfidf_pipeline_in_memory

REPO_ROOT = Path(__file__).resolve().parents[1]
URLS_50_PATH = REPO_ROOT / "data" / "urls" / "urls_50.txt"


class TestCrawlToHDFSPipeline(unittest.TestCase):
    """Tests Stage 0 -> Stage 1 -> Stage 2 -> HDFS ingestion pipeline (Task T18)."""

    def test_normalize_hdfs_uri_variants(self) -> None:
        self.assertEqual(
            normalize_hdfs_uri("hdfs://namenode:9000/data/clean/"),
            ("hdfs://namenode:9000/data/clean", "/data/clean"),
        )
        self.assertEqual(
            normalize_hdfs_uri("/data/wiki_clean"),
            ("hdfs://namenode:9000/data/wiki_clean", "/data/wiki_clean"),
        )
        self.assertEqual(
            normalize_hdfs_uri("data/clean"),
            ("hdfs://namenode:9000/data/clean", "/data/clean"),
        )

    def test_urls_50_dataset_loads_cleanly(self) -> None:
        self.assertTrue(URLS_50_PATH.exists(), f"Missing {URLS_50_PATH}")
        unique_urls, total_lines, dropped = load_and_dedup_urls(URLS_50_PATH)
        self.assertEqual(total_lines, 50)
        self.assertEqual(len(unique_urls), 50)
        self.assertEqual(dropped, 0)

    def test_end_to_end_crawl_clean_and_spark_tfidf_handoff(self) -> None:
        fake_pages = {
            "https://en.wikipedia.org/wiki/MapReduce": {
                "doc_id": "MapReduce",
                "url": "https://en.wikipedia.org/wiki/MapReduce",
                "status": 200,
                "html": (
                    '<html><head><link rel="canonical" href="https://en.wikipedia.org/wiki/MapReduce"/></head>'
                    '<body><div id="mw-content-text"><div class="mw-parser-output">'
                    '<table class="infobox"><tr><th>Boilerplate</th></tr></table>'
                    "<p>MapReduce processes distributed datasets across Hadoop clusters.</p>"
                    "</div></div></body></html>"
                ),
            },
            "https://en.wikipedia.org/wiki/Apache_Spark": {
                "doc_id": "Apache_Spark",
                "url": "https://en.wikipedia.org/wiki/Apache_Spark",
                "status": 200,
                "html": (
                    '<html><head><link rel="canonical" href="https://en.wikipedia.org/wiki/Apache_Spark"/></head>'
                    '<body><div id="mw-content-text"><div class="mw-parser-output">'
                    "<p>Apache Spark caches resilient distributed datasets in memory.</p>"
                    "</div></div></body></html>"
                ),
            },
            # MediaWiki alias redirecting to Apache_Spark (must be deduplicated!)
            "https://en.wikipedia.org/wiki/Spark_(software)": {
                "doc_id": "Spark_(software)",
                "url": "https://en.wikipedia.org/wiki/Spark_(software)",
                "status": 200,
                "html": (
                    '<html><head><link rel="canonical" href="https://en.wikipedia.org/wiki/Apache_Spark"/></head>'
                    '<body><div id="mw-content-text"><div class="mw-parser-output">'
                    "<p>Apache Spark caches resilient distributed datasets in memory.</p>"
                    "</div></div></body></html>"
                ),
            },
            # Page with no article body (must be dropped in Stage 2)
            "https://en.wikipedia.org/wiki/Empty_Page": {
                "doc_id": "Empty_Page",
                "url": "https://en.wikipedia.org/wiki/Empty_Page",
                "status": 200,
                "html": "<html><body><div>No mw-content-text</div></body></html>",
            },
        }

        def fake_fetch(self_fetcher: object, url: str) -> dict | None:
            return fake_pages.get(url)

        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            urls_file = tmp_dir / "urls_test.txt"
            urls_file.write_text(
                "\n".join(
                    [
                        "https://en.wikipedia.org/wiki/MapReduce#Architecture",
                        "https://en.wikipedia.org/wiki/MapReduce",  # Pre-fetch duplicate
                        "https://en.wikipedia.org/wiki/Apache_Spark",
                        "https://en.wikipedia.org/wiki/Spark_(software)",  # Post-redirect duplicate
                        "https://en.wikipedia.org/wiki/Empty_Page",  # Empty body
                        "https://en.wikipedia.org/wiki/Missing_404",  # HTTP 404 -> None
                    ]
                )
                + "\n",
                encoding="utf-8",
            )

            raw_dir = tmp_dir / "raw"
            clean_dir = tmp_dir / "clean"
            metrics_path = tmp_dir / "metrics.json"

            with patch("crawler.wiki_fetcher.WikiFetcher.fetch", new=fake_fetch):
                summary = run_crawl_to_hdfs_pipeline(
                    input_urls_path=urls_file,
                    local_raw_dir=raw_dir,
                    local_clean_dir=clean_dir,
                    mode="thread",
                    workers=3,
                    shards=2,
                    min_delay=0.0,
                    max_delay=0.0,
                    skip_hdfs=True,
                    metrics_out=metrics_path,
                )

            self.assertEqual(summary["total_input_lines"], 6)
            self.assertEqual(summary["pre_dedup_dropped"], 1)
            self.assertEqual(summary["urls_dispatched"], 5)
            self.assertEqual(summary["failed_or_skipped"], 1)
            self.assertEqual(summary["redirect_dedup_dropped"], 1)
            self.assertEqual(summary["raw_unique_docs"], 3)
            self.assertEqual(summary["empty_after_clean_dropped"], 1)
            self.assertEqual(summary["clean_unique_docs"], 2)

            # Read Stage 2 shards and verify Stage 3A Spark TF-IDF consumes them cleanly
            all_clean_lines: list[str] = []
            for shard_file in sorted(clean_dir.glob("part-*.jsonl")):
                all_clean_lines.extend(
                    shard_file.read_text(encoding="utf-8").splitlines()
                )
            self.assertEqual(len(all_clean_lines), 2)

            for line in all_clean_lines:
                payload = json.loads(line)
                self.assertEqual(
                    set(payload.keys()), {"doc_id", "url", "total_terms", "tokens"}
                )
                self.assertEqual(payload["total_terms"], len(payload["tokens"]))
                self.assertGreater(payload["total_terms"], 0)
                self.assertNotIn("boilerplate", payload["tokens"])

            num_docs, tfidf_records = simulate_tfidf_pipeline_in_memory(all_clean_lines)
            self.assertEqual(num_docs, 2)
            self.assertGreater(len(tfidf_records), 0)

    def test_docker_hdfs_upload_transport(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            clean_docs, _ = clean_and_dedup_raw_records(
                [
                    {
                        "doc_id": "MapReduce",
                        "url": "https://en.wikipedia.org/wiki/MapReduce",
                        "status": 200,
                        "html": '<div id="mw-content-text"><p>MapReduce cluster model</p></div>',
                    }
                ]
            )
            shards = write_clean_jsonl_shards(clean_docs, tmp_dir, num_shards=1)

            with (
                patch("pipeline.crawl_to_hdfs.is_tcp_reachable", return_value=False),
                patch(
                    "pipeline.crawl_to_hdfs.shutil.which",
                    side_effect=lambda cmd: "/usr/bin/docker" if cmd == "docker" else None,
                ),
                patch("pipeline.crawl_to_hdfs.subprocess.run") as mock_run,
            ):
                transport = upload_local_shards_to_hdfs(shards, "/data/wiki_clean")

            self.assertEqual(transport, "docker_namenode_cli")
            executed_cmds = [" ".join(call.args[0]) for call in mock_run.call_args_list]
            self.assertTrue(
                any("hdfs dfs -mkdir -p /data/wiki_clean" in c for c in executed_cmds)
            )
            self.assertTrue(
                any("hdfs dfs -put -f" in c and "/data/wiki_clean/part-00000.jsonl" in c for c in executed_cmds)
            )


if __name__ == "__main__":
    unittest.main()
