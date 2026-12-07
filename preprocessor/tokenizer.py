
"""NLP tokenizer, stopword filter, and end-to-end text preprocessor."""

import argparse
import json
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable

from preprocessor.html_parser import WikiHTMLParser

#1. Configuration
DEFAULT_STOPWORDS_PATH = Path(__file__).with_name("stopwords.txt")

#2. Stopword loader
def load_stopwords(path: Path | str | None = None) -> frozenset[str]:
    """Load stopwords from a local UTF-8 text file (one word per line)."""
    target = Path(path) if path is not None else DEFAULT_STOPWORDS_PATH
    if not target.exists():
        return frozenset()

    words: set[str] = set()
    with target.open("r", encoding="utf-8") as f:
        for line in f:
            word = line.strip().lower()
            # Ignore empty lines and comment lines starting with '#'
            if word and not word.startswith("#"):
                words.add(word)
    return frozenset(words)

# 3. Clean document data class
@dataclass(frozen=True)
class CleanDocument:
    """Represents a cleaned Wikipedia document matching Stage 2 Data Contract."""

    doc_id: str
    url: str
    total_terms: int
    tokens: list[str]

    def to_json_line(self) -> str:
        """Serialize this document into a single-line UTF-8 JSON string."""
        payload = {
            "doc_id": self.doc_id,
            "url": self.url,
            "total_terms": self.total_terms,
            "tokens": self.tokens,
        }
        return json.dumps(payload, ensure_ascii=False)

#4. NLP tokenizer
class WikiTokenizer:
    """Lowercases, extracts [a-z0-9] tokens, drops pure numbers and stopwords."""

    def __init__(
        self,
        stopwords: Iterable[str] | None = None,
        min_length: int = 2,
    ) -> None:
        """Initialize the tokenizer with an offline stopword set and min token length."""
        if stopwords is None:
            self.stopwords = load_stopwords()
        else:
            self.stopwords = frozenset(
                w.strip().lower()
                for w in stopwords
                if w.strip()
            )
        self.min_length = min_length

    def tokenize(self, text: str | None) -> list[str]:
        """Convert plain text into cleaned lowercase tokens."""
        if not text or not isinstance(text, str):
            return []

        raw_tokens = re.findall(r"[a-z0-9]+", text.lower())
        return [
            tok
            for tok in raw_tokens
            if len(tok) >= self.min_length
            and not tok.isdigit()
            and tok not in self.stopwords
        ]

#5. End-to-end text preprocessor
class WikiTextPreprocessor:
    """Combines WikiHTMLParser and WikiTokenizer (matches StarUML Class Diagram)."""

    def __init__(
        self,
        parser: WikiHTMLParser | None = None,
        tokenizer: WikiTokenizer | None = None,
    ) -> None:
        """Initialize the preprocessor with HTML parser and NLP tokenizer components."""
        self.parser = parser or WikiHTMLParser()
        self.tokenizer = tokenizer or WikiTokenizer()

    def extract_clean_text(self, html: str | None) -> str:
        """Extract clean plain text from raw Wikipedia HTML."""
        return self.parser.extract_text(html)

    def tokenize_and_filter(self, text: str | None) -> list[str]:
        """Tokenize plain text and remove stopwords and numeric noise."""
        return self.tokenizer.tokenize(text)


    def transform(
        self,
        doc_id: str,
        url: str,
        html: str | None,
    ) -> CleanDocument | None:
        """Transform raw Wikipedia HTML into a CleanDocument, or None if empty."""
        if not doc_id or not isinstance(doc_id, str) or not doc_id.strip():
            return None

        clean_url = url.strip() if isinstance(url, str) else ""

        clean_text = self.extract_clean_text(html)
        tokens = self.tokenize_and_filter(clean_text)
        # Skip empty documents to avoid division-by-zero in TF calculation
        if not tokens:
            return None
        return CleanDocument(
            doc_id=doc_id.strip(),
            url=clean_url,
            total_terms=len(tokens),
            tokens=tokens,
        )


    def transform_raw_record(self, record: dict) -> CleanDocument | None:
        """Validate a Stage 1 RawWikiPage dict and transform it into CleanDocument."""
        if not isinstance(record, dict):
            return None
        if record.get("status") != 200:
            return None

        doc_id = record.get("doc_id")
        url = record.get("url")
        html = record.get("html")
        if not isinstance(doc_id, str) or not isinstance(url, str):
            return None

        return self.transform(doc_id, url, html)


#6. Convenience functions & Stage 1 -> Stage 2 JSONL runner
def tokenize_text(text: str | None) -> list[str]:
    """Convenience function to tokenize text with default offline stopwords."""
    return WikiTokenizer().tokenize(text)


def clean_raw_jsonl(input_path: Path | str, output_path: Path | str) -> tuple[int, int]:
    """Read Stage 1 JSONL, deduplicate doc_id, and write Stage 2 CleanDocument JSONL."""
    preprocessor = WikiTextPreprocessor()
    src, dst = Path(input_path), Path(output_path)
    dst.parent.mkdir(parents=True, exist_ok=True)

    seen_ids: set[str] = set()
    kept = skipped = 0

    with (
        src.open("r", encoding="utf-8") as fin,
        dst.open("w", encoding="utf-8", newline="\n") as fout,
    ):
        for line in fin:
            if not line.strip():
                continue
            try:
                doc = preprocessor.transform_raw_record(json.loads(line))
            except json.JSONDecodeError:
                doc = None

            if doc is None or doc.doc_id in seen_ids:
                skipped += 1
                continue

            seen_ids.add(doc.doc_id)
            fout.write(doc.to_json_line() + "\n")
            kept += 1

    return kept, skipped


#7. CLI & Self-test
if __name__ == "__main__":
    cli = argparse.ArgumentParser(description="Clean Stage 1 JSONL to Stage 2 JSONL.")
    cli.add_argument("--input", type=Path, help="Stage 1 RawWikiPage JSONL path")
    cli.add_argument("--output", type=Path, help="Stage 2 CleanDocument JSONL path")
    args = cli.parse_args()

    if args.input and args.output:
        kept, skipped = clean_raw_jsonl(args.input, args.output)
        print(f"Done! Kept: {kept} | Skipped: {skipped} | Output: {args.output}")
    elif args.input or args.output:
        cli.error("Please provide both --input and --output.")
    else:
        #Test 1: Tokenization and stopword filtering
        sample_text = (
            "Apache Spark 3.5 processes big data via RDD and HTTP2! "
            "See [1] ISBN 978, retrieved 2024 from Wikipedia."
        )
        tokens = tokenize_text(sample_text)
        print("Tokens:", tokens)
        assert "spark" in tokens
        assert "http2" in tokens
        assert "978" not in tokens
        assert "2024" not in tokens
        assert "isbn" not in tokens
        assert "retrieved" not in tokens

        #Test 2: End-to-end HTML preprocessing
        sample_html = (
            '<div id="mw-content-text"><div class="mw-parser-output">'
            "<p>MapReduce runs in parallel (2004).</p>"
            "</div></div>"
        )
        doc = WikiTextPreprocessor().transform(
            "MapReduce",
            "https://en.wikipedia.org/wiki/MapReduce",
            sample_html,
        )
        assert doc is not None
        print("CleanDocument JSONL:", doc.to_json_line())

        #Test 3: Empty document handling
        assert WikiTextPreprocessor().transform(
            "Empty",
            "https://example.com",
            "",
        ) is None
        print("SELF-TEST PASSED!")
