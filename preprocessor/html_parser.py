"""Wikipedia HTML parser module for extracting clean article body text."""

from __future__ import annotations

import re
from typing import Iterable

from bs4 import BeautifulSoup, FeatureNotFound

# Default CSS selectors for Wikipedia boilerplate and non-article elements
DEFAULT_JUNK_SELECTORS: tuple[str, ...] = (
    "script", "style", "noscript", "table", "sup.reference", ".reference",
    ".reflist", ".refbegin", ".mw-references-wrap", ".mw-editsection",
    ".infobox", ".navbox", ".vertical-navbox", ".sidebar", ".sistersitebox",
    ".authority-control", ".toc", "#toc", ".hatnote", ".metadata", ".ambox",
    ".mbox-small", ".shortdescription", ".noprint", ".printfooter",
    ".catlinks", ".mwe-math-element", "figure", "figcaption", ".thumb",
    ".citation", ".cs1-hidden-error", ".cs1-maint", ".cs1-code",
)


class WikiHTMLParser:
    """Extracts clean plain text from raw Wikipedia HTML pages."""

    def __init__(
        self,
        junk_selectors: Iterable[str] = DEFAULT_JUNK_SELECTORS,
        parser_backend: str = "lxml",
    ) -> None:
        self.junk_selectors = tuple(junk_selectors)
        self.parser_backend = parser_backend

    def extract_text(self, html: str | None) -> str:
        """Extract cleaned article body text from a raw Wikipedia HTML string."""
        if not isinstance(html, str) or not html.strip():
            return ""

        soup = self._make_soup(html)
        content = (
            soup.select_one("#mw-content-text .mw-parser-output")
            or soup.select_one("#mw-content-text")
        )
        if content is None:
            return ""

        if self.junk_selectors:
            joined_selectors = ", ".join(self.junk_selectors)
            for tag in content.select(joined_selectors):
                tag.decompose()

        # Keep a space between adjacent tags so words do not merge together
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
