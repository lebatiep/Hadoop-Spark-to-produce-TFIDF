"""NLP tokenizer, stopword filter, and end-to-end text preprocessor."""

from __future__ import annotations

import argparse
import json
import pkgutil
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable

from preprocessor.html_parser import WikiHTMLParser

DEFAULT_STOPWORDS_PATH = Path(__file__).with_name("stopwords.txt")


def load_stopwords(path: Path | str | None = None) -> frozenset[str]:
    """Load stopwords from a local UTF-8 text file or PySpark `--py-files` zip bundle."""
    if path is None:
        target = DEFAULT_STOPWORDS_PATH
    else:
        target = Path(path)

    if not target.exists():
        if path is None:
            try:
                data = pkgutil.get_data("preprocessor", "stopwords.txt")
            except OSError:
                data = None
            if data is not None:
                return frozenset(
                    line.strip().lower()
                    for line in data.decode("utf-8").splitlines()
                    if line.strip() and not line.strip().startswith("#")
                )
        return frozenset()

    words: set[str] = set()
    with target.open("r", encoding="utf-8") as f:
        for line in f:
            word = line.strip().lower()
            if word and not word.startswith("#"):
                words.add(word)
    return frozenset(words)


@dataclass(frozen=True)
class CleanDocument:
    """Cleaned Wikipedia document matching Stage 2 Data Contract."""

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


class WikiTokenizer:
    """Lowercases, extracts [a-z0-9] tokens, drops pure numbers and stopwords."""

    def __init__(self, stopwords: Iterable[str] | None = None, min_length: int = 2) -> None:
        if stopwords is None:
            self.stopwords = load_stopwords()
        else:
            custom_words: set[str] = set()
            for w in stopwords:
                cleaned = w.strip().lower()
                if cleaned:
                    custom_words.add(cleaned)
            self.stopwords = frozenset(custom_words)

        self.min_length = min_length

    def tokenize(self, text: str | None) -> list[str]:
        """Convert plain text into cleaned lowercase tokens."""
        if not isinstance(text, str) or not text:
            return []

        tokens: list[str] = []
        for tok in re.findall(r"[a-z0-9]+", text.lower()):
            if len(tok) >= self.min_length and not tok.isdigit() and tok not in self.stopwords:
                tokens.append(tok)
        return tokens


class WikiTextPreprocessor:
    """Combines WikiHTMLParser and WikiTokenizer into Stage 2 CleanDocument."""

    def __init__(
        self,
        parser: WikiHTMLParser | None = None,
        tokenizer: WikiTokenizer | None = None,
    ) -> None:
        self.parser = parser or WikiHTMLParser()
        self.tokenizer = tokenizer or WikiTokenizer()

    def transform(self, doc_id: str, url: str, html: str | None) -> CleanDocument | None:
        """Transform raw Wikipedia HTML into a CleanDocument, or None if empty."""
        if not isinstance(doc_id, str) or not doc_id.strip():
            return None

        clean_text = self.parser.extract_text(html)
        tokens = self.tokenizer.tokenize(clean_text)
        # Skip empty documents to avoid division-by-zero in TF calculation
        if not tokens:
            return None

        clean_url = url.strip() if isinstance(url, str) else ""
        return CleanDocument(
            doc_id=doc_id.strip(),
            url=clean_url,
            total_terms=len(tokens),
            tokens=tokens,
        )

    def transform_raw_record(self, record: dict) -> CleanDocument | None:
        """Validate a Stage 1 RawWikiPage dict and transform it into CleanDocument."""
        if not isinstance(record, dict) or record.get("status") != 200:
            return None
        if not isinstance(record.get("url"), str):
            return None

        return self.transform(
            doc_id=record.get("doc_id", ""),
            url=record["url"],
            html=record.get("html"),
        )


def tokenize_text(text: str | None) -> list[str]:
    """Convenience function to tokenize text with default offline stopwords."""
    return WikiTokenizer().tokenize(text)


def clean_raw_jsonl(input_path: Path | str, output_path: Path | str) -> tuple[int, int]:
    """Read Stage 1 JSONL, deduplicate doc_id, and write Stage 2 CleanDocument JSONL."""
    preprocessor = WikiTextPreprocessor()
    src = Path(input_path)
    dst = Path(output_path)
    dst.parent.mkdir(parents=True, exist_ok=True)

    seen_ids: set[str] = set()
    kept = 0
    skipped = 0

    with src.open("r", encoding="utf-8") as fin, dst.open("w", encoding="utf-8", newline="\n") as fout:
        for line in fin:
            if not line.strip():
                continue

            try:
                record = json.loads(line)
                doc = preprocessor.transform_raw_record(record)
            except json.JSONDecodeError:
                doc = None

            if doc is None or doc.doc_id in seen_ids:
                skipped += 1
                continue

            seen_ids.add(doc.doc_id)
            fout.write(doc.to_json_line() + "\n")
            kept += 1

    return kept, skipped


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description="Clean Stage 1 JSONL to Stage 2 JSONL.")
    cli.add_argument("--input", type=Path, required=True, help="Stage 1 RawWikiPage JSONL path")
    cli.add_argument("--output", type=Path, required=True, help="Stage 2 CleanDocument JSONL path")
    args = cli.parse_args()

    kept, skipped = clean_raw_jsonl(args.input, args.output)
    print(f"Done! Kept: {kept} | Skipped: {skipped} | Output: {args.output}")
