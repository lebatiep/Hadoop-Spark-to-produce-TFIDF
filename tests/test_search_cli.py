import subprocess
import sys
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from app.search_cli import load_index, rank_pages, resolve_hdfs_cat_command


SAMPLE = Path(__file__).resolve().parents[1] / "data/mock/mock_merged_tfidf.jsonl"


class SearchCLITest(unittest.TestCase):
    def test_jsonl_top_and_keyword_search(self):
        command = [sys.executable, "-m", "app.search_cli", str(SAMPLE)]
        top = subprocess.check_output(command + ["--limit", "1", "top"], text=True)
        self.assertIn("hadoop", top)
        self.assertNotIn("spark", top)
        pages = subprocess.check_output(command + ["search", "SPARK"], text=True)
        self.assertLess(pages.index("Apache_Spark"), pages.index("MapReduce"))
        self.assertIn("0.040547  Apache_Spark  https://en.wikipedia.org/wiki/Apache_Spark", pages)
        limited = subprocess.check_output(command + ["--limit", "1", "search", "spark"], text=True)
        self.assertNotIn("MapReduce", limited)

    @patch("app.search_cli.subprocess.run")
    def test_hdfs_uses_spark_parts(self, run):
        source = "hdfs://namenode:9000/output/merged_tfidf"
        run.return_value.stdout = SAMPLE.read_text(encoding="utf-8")
        self.assertEqual(load_index(source), load_index(str(SAMPLE)))
        self.assertEqual(run.call_args.args[0][-1], source + "/part-*")

    def test_legacy_document_object_keeps_its_link(self):
        with TemporaryDirectory() as directory:
            part = Path(directory) / "part-00000"
            part.write_text(
                '{"term":"spark","top_docs":[{"doc_id":"Spark",'
                '"tfidf":0.2,"url":"https://en.wikipedia.org/wiki/Spark"}]}',
                encoding="utf-8",
            )
            index = load_index(directory)
        self.assertEqual(rank_pages(index, "spark", 1)[0]["url"], "https://en.wikipedia.org/wiki/Spark")

    @patch("app.search_cli.shutil.which")
    def test_native_ubuntu_hdfs_cli_preferred_over_docker(self, which_mock):
        which_mock.return_value = "/opt/hadoop/bin/hdfs"
        cmd = resolve_hdfs_cat_command("hdfs://master-node:9000/output/merged_tfidf/part-*")
        self.assertEqual(
            cmd,
            ["/opt/hadoop/bin/hdfs", "dfs", "-cat", "hdfs://master-node:9000/output/merged_tfidf/part-*"],
        )
