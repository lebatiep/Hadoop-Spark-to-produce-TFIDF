from string import Template
import unittest

from app.search_cli import load_index
from app.web_app import HERE, SAMPLE, page_label, render


class WebAppTest(unittest.TestCase):
    def setUp(self):
        self.template = Template((HERE / "web_app.html").read_text(encoding="utf-8"))
        self.index = load_index(str(SAMPLE))

    def test_ranking_and_search(self):
        output = render(self.template, self.index, "SPARK", 5)
        ranking = output.split("<tbody>", 1)[1].split("</tbody>", 1)[0]
        self.assertLess(ranking.index(">hadoop</a>"), ranking.index(">spark</a>"))
        self.assertLess(output.index(">Apache Spark</a>"), output.index(">MapReduce</a>"))
        self.assertIn('<option value="5" selected>', output)
        self.assertIn("https://en.wikipedia.org/wiki/Apache_Spark", output)
        limited = render(self.template, self.index, "spark", 1)
        self.assertIn(">hadoop</a>", limited)
        self.assertNotIn(">spark</a></th>", limited)
        self.assertNotIn(">MapReduce</a>", limited)

    def test_missing_term_and_safe_output(self):
        output = render(self.template, self.index, "<script>", 10)
        self.assertIn("&lt;script&gt;", output)
        self.assertNotIn("<script>", output)
        self.assertEqual(page_label({"doc_id": "<page>", "url": "javascript:alert(1)"}), "&lt;page&gt;")
