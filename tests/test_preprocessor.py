
"""Automated unit tests for Wikipedia HTML Parser and NLP Tokenizer (T28)."""

from __future__ import annotations

import json
import re
from pathlib import Path

from preprocessor.html_parser import WikiHTMLParser, extract_clean_text
from preprocessor.tokenizer import (
    CleanDocument,
    WikiTextPreprocessor,
    WikiTokenizer,
    clean_raw_jsonl,
    load_stopwords,
    tokenize_text,
)

REPO_ROOT = Path(__file__).resolve().parent.parent

def test_parser_extracts_article_and_removes_wikipedia_noise() -> None:
    """Verify main article extraction strips infoboxes, scripts, refs, and keeps spaces."""
    html = """
    <html>
      <head>
        <script>alert("noise");</script>
        <style>body { color: red; }</style>
      </head>
      <body>
        <div id="mw-navigation">Navigation menu outside content</div>
        <div id="mw-content-text">
          <div class="mw-parser-output">
            <table class="infobox"><tr><th>Infobox data</th></tr></table>
            <div id="toc" class="toc">Table of contents</div>
            <figure><figcaption>Caption noise</figcaption></figure>
            <h2>Overview<span class="mw-editsection">[edit]</span></h2>
            <p>
              <b>Apache</b><i>Spark</i> processes big data
              <sup class="reference">[1]</sup>.
            </p>
            <div class="reflist">1. Reference noise ISBN 978</div>
            <cite class="citation web cs1">LCCN JSTOR boilerplate</cite>
            <span class="cs1-hidden-error">CS1 maint: hidden warning</span>
          </div>
        </div>
      </body>
    </html>
    """
    clean = extract_clean_text(html)

    assert "Apache Spark processes big data" in clean
    assert "Navigation menu" not in clean
    assert "Infobox data" not in clean
    assert "Table of contents" not in clean
    assert "Caption noise" not in clean
    assert "[edit]" not in clean
    assert "[1]" not in clean
    assert "Reference noise" not in clean
    assert "alert(" not in clean
    assert "color: red" not in clean
    assert "LCCN JSTOR" not in clean
    assert "CS1 maint" not in clean

def test_parser_handles_weird_and_missing_html_without_crashing() -> None:
    """Ensure malformed, non-Wikipedia, blank, or None HTML inputs fail gracefully."""
    parser = WikiHTMLParser()

    assert parser.extract_text("") == ""
    assert parser.extract_text("   \n\t  ") == ""
    assert parser.extract_text(None) == ""
    assert parser.extract_text("<html><body><p>Not a Wikipedia page</p></body></html>") == ""

    #Fallback when #mw-content-text exists without .mw-parser-output and tags are unclosed.
    broken_html = (
        '<div id="mw-content-text"><p>Distributed '
        '<b>systems<div>fault tolerance'
    )
    extracted = parser.extract_text(broken_html)
    assert "Distributed systems fault tolerance" in extracted

def test_tokenizer_normalizes_and_filters_tokens() -> None:
    """Verify lowercase normalization, [a-z0-9] regex, pure-number drop, and stopwords."""
    text = (
        "Apache Spark 3.5 (2024) runs on HTTP2 & IPv6! "
        "Don't keep ISBN 978, DOI, LCCN, JSTOR, CS1, Wikidata, or retrieved citations."
    )
    tokens = tokenize_text(text)

    assert "apache" in tokens
    assert "spark" in tokens
    assert "runs" in tokens
    assert "http2" in tokens
    assert "ipv6" in tokens

    for noisy in (
        "2024", "978", "3", "5", "don", "on",
        "isbn", "doi", "lccn", "jstor", "cs1", "wikidata", "retrieved"
    ):
        assert noisy not in tokens

    assert all(
        re.fullmatch(r"[a-z0-9]{2,}", tok) and not tok.isdigit()
        for tok in tokens
    )

def test_tokenizer_handles_unicode_emojis_and_math_symbols() -> None:
    """Ensure non-ASCII Unicode, accents, math symbols, and emojis never crash preprocessing."""
    weird_html = """
    <div id="mw-content-text">
      <div class="mw-parser-output">
        <p>
          Distributed 🚀 computing café naïve α + β ≤ ∑ λ
          中文 日本語 MapReduce™ framework!
        </p>
      </div>
    </div>
    """
    doc = WikiTextPreprocessor().transform(
        "Unicode_Test",
        "https://en.wikipedia.org/wiki/Unicode_Test",
        weird_html,
    )

    assert doc is not None
    assert "distributed" in doc.tokens
    assert "computing" in doc.tokens
    assert "mapreduce" in doc.tokens
    assert "framework" in doc.tokens
    assert doc.total_terms == len(doc.tokens)

def test_preprocessor_handles_very_long_article() -> None:
    """Verify long Wikipedia articles process cleanly and satisfy CleanDocument invariants."""
    paragraph = (
        "<p>MapReduce cluster schedules parallel distributed tasks "
        "across Hadoop nodes reliably [1].</p>"
    )
    long_html = (
        '<div id="mw-content-text"><div class="mw-parser-output">'
        + '<table class="infobox"><tr><td>Infobox</td></tr></table>'
        + (paragraph * 2000)
        + "</div></div>"
    )

    doc = WikiTextPreprocessor().transform(
        "Long_Article",
        "https://en.wikipedia.org/wiki/Long_Article",
        long_html,
    )

    assert doc is not None
    assert doc.doc_id == "Long_Article"
    assert doc.total_terms == len(doc.tokens)
    assert doc.total_terms >= 16000
    assert "mapreduce" in doc.tokens
    assert "infobox" not in doc.tokens

    parsed = json.loads(doc.to_json_line())
    assert parsed["total_terms"] == doc.total_terms

def test_preprocessor_returns_none_for_empty_or_stopword_only_pages() -> None:
    """Ensure empty or stopword-only pages return None to prevent division-by-zero in TF."""
    preprocessor = WikiTextPreprocessor()

    assert preprocessor.transform("Empty", "https://example.com", "") is None
    assert preprocessor.transform("NoneHTML", "https://example.com", None) is None
    assert preprocessor.transform("NoContent", "https://example.com", "<div>Hi</div>") is None

    noise_only_html = """
    <div id="mw-content-text">
      <div class="mw-parser-output">
        <table class="infobox"><tr><td>Important infobox only</td></tr></table>
        <p>The is of in and 2024 [1] ISBN 978 retrieved.</p>
      </div>
    </div>
    """
    assert preprocessor.transform(
        "NoiseOnly", "https://example.com", noise_only_html
    ) is None

def test_clean_document_json_contract_and_custom_tokenizer() -> None:
    """Check single-line JSONL serialization and custom stopword/min_length overrides."""
    tokenizer = WikiTokenizer(stopwords=["customnoise"], min_length=3)
    tokens = tokenizer.tokenize("Go IO customnoise Spark RDD")
    assert tokens == ["spark", "rdd"]

    doc = CleanDocument(
        doc_id="Test_Doc",
        url="https://en.wikipedia.org/wiki/Test_Doc",
        total_terms=len(tokens),
        tokens=tokens,
    )
    line = doc.to_json_line()
    assert "\n" not in line
    payload = json.loads(line)
    assert set(payload.keys()) == {"doc_id", "url", "total_terms", "tokens"}
    assert payload["total_terms"] == 2

def test_offline_stopwords_and_mock_data_contract() -> None:
    """Verify local stopwords.txt and mock_clean_10.jsonl match Stage 2 Data Contract."""
    stopwords = load_stopwords()
    assert isinstance(stopwords, frozenset)
    assert len(stopwords) >= 150
    assert "the" in stopwords
    assert "isbn" in stopwords
    assert not any(word.startswith("#") for word in stopwords)

    mock_path = REPO_ROOT / "data" / "mock" / "mock_clean_10.jsonl"
    assert mock_path.exists()

    lines = [
        line
        for line in mock_path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    assert len(lines) == 10

    for line in lines:
        record = json.loads(line)
        assert set(record.keys()) == {"doc_id", "url", "total_terms", "tokens"}
        assert isinstance(record["doc_id"], str) and record["doc_id"]
        assert record["total_terms"] == len(record["tokens"])
        assert record["total_terms"] > 0
        assert all(
            isinstance(tok, str)
            and re.fullmatch(r"[a-z0-9]{2,}", tok)
            and not tok.isdigit()
            for tok in record["tokens"]
        )


def test_stage1_raw_jsonl_cleaner_filters_and_deduplicates(tmp_path: Path) -> None:
    """Verify Stage 1 -> Stage 2 JSONL cleaning drops bad rows and duplicate doc_ids."""
    raw_file = tmp_path / "raw.jsonl"
    clean_file = tmp_path / "clean.jsonl"
    html_ok = (
        '<div id="mw-content-text"><div class="mw-parser-output">'
        "<p>Apache Spark</p></div></div>"
    )
    html_empty = (
        '<div id="mw-content-text"><div class="mw-parser-output">'
        "<p>The is 2024</p></div></div>"
    )

    rows = [
        json.dumps({"doc_id": "Spark", "url": "https://en.wikipedia.org/wiki/Spark", "status": 200, "html": html_ok}),
        "{broken json",
        json.dumps({"doc_id": "Spark", "url": "https://en.wikipedia.org/wiki/Spark", "status": 200, "html": html_ok}),
        json.dumps({"doc_id": "   ", "url": "https://en.wikipedia.org/wiki/Blank", "status": 200, "html": html_ok}),
        json.dumps({"doc_id": "NotFound", "url": "https://en.wikipedia.org/wiki/NotFound", "status": 404, "html": html_ok}),
        json.dumps({"doc_id": "StopOnly", "url": "https://en.wikipedia.org/wiki/StopOnly", "status": 200, "html": html_empty}),
        json.dumps({"doc_id": "Hadoop", "url": "https://en.wikipedia.org/wiki/Hadoop", "status": 200, "html": html_ok}),
    ]
    raw_file.write_text("\n".join(rows) + "\n", encoding="utf-8")

    kept, skipped = clean_raw_jsonl(raw_file, clean_file)
    assert (kept, skipped) == (2, 5)

    out_lines = clean_file.read_text(encoding="utf-8").splitlines()
    assert [json.loads(line)["doc_id"] for line in out_lines] == ["Spark", "Hadoop"]