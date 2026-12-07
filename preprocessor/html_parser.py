"""Wikipedia HTML parser module for extracting clean article body text."""

import re
from typing import Iterable

from bs4 import BeautifulSoup, FeatureNotFound

# Default CSS selectors for Wikipedia boilerplate and non-article elements
DEFAULT_JUNK_SELECTORS: tuple[str, ...] = (
    "script",
    "style",
    "noscript",
    "table",
    "sup.reference",
    ".reference",
    ".reflist",
    ".refbegin",
    ".mw-references-wrap",
    ".mw-editsection",
    ".infobox",
    ".navbox",
    ".vertical-navbox",
    ".sidebar",
    ".sistersitebox",
    ".authority-control",
    ".toc",
    "#toc",
    ".hatnote",
    ".metadata",
    ".ambox",
    ".mbox-small",
    ".shortdescription",
    ".noprint",
    ".printfooter",
    ".catlinks",
    ".mwe-math-element",
    "figure",
    "figcaption",
    ".thumb",
)


class WikiHTMLParser:
    """Extracts clean plain text from raw Wikipedia HTML pages."""

    def __init__(
        self,
        junk_selectors: Iterable[str] = DEFAULT_JUNK_SELECTORS,
        parser_backend: str = "lxml",
    ) -> None:
        """Initialize the parser with junk CSS selectors and a BeautifulSoup backend."""
        self.junk_selectors = tuple(junk_selectors)
        self.parser_backend = parser_backend

    def extract_text(self, html: str | None) -> str:
        """Extract cleaned article body text from a raw Wikipedia HTML string."""
        # Guard against None, non-string, or blank HTML input
        if not html or not isinstance(html, str) or not html.strip():
            return ""

        soup = self._make_soup(html)
        content = (
            soup.select_one("#mw-content-text .mw-parser-output")
            or soup.select_one("#mw-content-text")
        )
        if content is None:
            return ""

        # Permanently remove non-content blocks before text extraction
        for selector in self.junk_selectors:
            for tag in content.select(selector):
                tag.decompose()

        # Use separator=" " to prevent adjacent inline tags from merging
        raw_text = content.get_text(separator=" ")
        return re.sub(r"\s+", " ", raw_text).strip()

    def _make_soup(self, html: str) -> BeautifulSoup:
        """Build a BeautifulSoup tree, falling back to html.parser if lxml is unavailable."""
        try:
            return BeautifulSoup(html, self.parser_backend)
        except FeatureNotFound:
            return BeautifulSoup(html, "html.parser")

def extract_clean_text(html: str | None) -> str:
    """Convenience function to extract clean Wikipedia article text with default settings."""
    return WikiHTMLParser().extract_text(html)

if __name__ == "__main__":
    sample_html = """
    <html>
      <head>
        <title>Test</title>
        <script>var a = 1;</script>
      </head>
      <body>
        <div id="mw-navigation">Navigation menu outside the article</div>
        <div id="mw-content-text">
          <div class="mw-parser-output">
            <table class="infobox">
              <tr><th>Infobox noise</th></tr>
            </table>
            <div id="toc" class="toc">Table of contents noise</div>
            <p>
              A MapReduce <b>program</b> is composed of a map procedure
              <sup class="reference">[1]</sup>.
            </p>
            <div class="reflist">
              1. Reference noise ISBN 978
            </div>
          </div>
        </div>
      </body>
    </html>
    """

    parser = WikiHTMLParser()
    result = parser.extract_text(sample_html)
    print("Test result:", repr(result))
    assert "program is composed" in result
    assert "Infobox noise" not in result
    assert "Navigation menu" not in result
    assert "[1]" not in result
    assert parser.extract_text("") == ""
    assert parser.extract_text(None) == ""
    print("SELF-TEST PASSED!")