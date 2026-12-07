"""
Single-page Wikipedia fetcher with Wikimedia-compliant User-Agent,
redirect-aware doc_id extraction, timeout control, and exponential backoff.

Conforms to Stage 1 Data Contract:
{"doc_id": "MapReduce", "url": "https://...", "status": 200, "html": "..."}
"""

from __future__ import annotations

import argparse
import json
import logging
import time
from pathlib import Path
from typing import Optional
from urllib.parse import unquote, urldefrag, urlparse

import requests

# Configure module-level logger
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("wiki_fetcher")

# Wikimedia requires a descriptive User-Agent with project/contact info to avoid HTTP 403
DEFAULT_USER_AGENT = (
    "USTH-DistributedSystems-TFIDF-Crawler/1.0 "
    "(https://github.com/lebatiep/Hadoop-Spark-to-produce-TFIDF; educational-project)"
)

# (connect_timeout_sec, read_timeout_sec)
DEFAULT_TIMEOUT: tuple[float, float] = (5.0, 15.0)

# HTTP status codes that represent temporary failures worth retrying
RETRYABLE_STATUS_CODES: set[int] = {429, 500, 502, 503, 504}


def normalize_url(raw_url: str) -> str:
    """
    Clean whitespace, quotes, Markdown backslash escapes (\\(, \\), \\#),
    and URL fragment anchors (#section).
    """
    cleaned = raw_url.strip().strip("\"'")
    if not cleaned:
        return ""
    # Unescape Markdown-escaped characters before parsing fragments
    cleaned = cleaned.replace("\\(", "(").replace("\\)", ")").replace("\\#", "#")
    clean_url, _fragment = urldefrag(cleaned)
    return clean_url.rstrip("\\").strip()


def extract_doc_id(final_url: str) -> str:
    """
    Extract the canonical Wikipedia page slug from the final post-redirect URL.
    Example: 'https://en.wikipedia.org/wiki/MapReduce' -> 'MapReduce'
    """
    clean_url, _ = urldefrag(final_url)
    parsed = urlparse(clean_url)
    slug = parsed.path.rstrip("/").split("/")[-1]
    return unquote(slug)


class WikiFetcher:
    """
    Fetches individual Wikipedia pages reliably over a reusable HTTP Session.
    """

    def __init__(
        self,
        user_agent: str = DEFAULT_USER_AGENT,
        timeout: tuple[float, float] = DEFAULT_TIMEOUT,
        max_retries: int = 3,
        backoff_factor: float = 1.0,
        session: Optional[requests.Session] = None,
    ) -> None:
        self.timeout = timeout
        self.max_retries = max_retries
        self.backoff_factor = backoff_factor
        self.session = session or requests.Session()
        self.session.headers.update(
            {
                "User-Agent": user_agent,
                "Accept": "text/html,application/xhtml+xml;q=0.9,*/*;q=0.8",
                "Accept-Language": "en-US,en;q=0.9",
            }
        )

    def _compute_sleep_seconds(
        self, attempt: int, response: Optional[requests.Response] = None
    ) -> float:
        """
        Compute backoff delay. Honors Wikipedia's Retry-After header on HTTP 429
        when present; otherwise uses exponential backoff: backoff_factor * (2 ** attempt).
        """
        if response is not None:
            retry_after = response.headers.get("Retry-After")
            if retry_after and retry_after.isdigit():
                return float(retry_after)
        return self.backoff_factor * (2**attempt)

    def fetch(self, raw_url: str) -> Optional[dict]:
        """
        Fetch a single Wikipedia URL and return a Stage-1 Data Contract dict,
        or None if the page does not exist or fails after all retries.
        """
        url = normalize_url(raw_url)
        if not url:
            return None

        for attempt in range(self.max_retries + 1):
            try:
                response = self.session.get(
                    url,
                    timeout=self.timeout,
                    allow_redirects=True,
                )
                status = response.status_code

                # Happy path: valid HTML document
                if status == 200:
                    response.encoding = response.encoding or "utf-8"
                    final_url = normalize_url(response.url)
                    doc_id = extract_doc_id(final_url)

                    if not doc_id:
                        logger.warning("Empty doc_id extracted from URL: %s", final_url)
                        return None

                    return {
                        "doc_id": doc_id,
                        "url": final_url,
                        "status": 200,
                        "html": response.text,
                    }

                # Permanent client errors (e.g., 404 Not Found, 403 Forbidden) -> do not retry
                if status not in RETRYABLE_STATUS_CODES:
                    logger.warning("Non-retryable HTTP %d for URL: %s", status, url)
                    return None

                # Retryable HTTP status (429 rate-limit or 5xx server error)
                if attempt < self.max_retries:
                    wait_sec = self._compute_sleep_seconds(attempt, response)
                    logger.warning(
                        "HTTP %d on %s (attempt %d/%d). Retrying in %.1fs...",
                        status,
                        url,
                        attempt + 1,
                        self.max_retries,
                        wait_sec,
                    )
                    time.sleep(wait_sec)
                else:
                    logger.error(
                        "Exhausted retries after HTTP %d for URL: %s", status, url
                    )
                    return None

            except requests.RequestException as exc:
                # Covers ConnectTimeout, ReadTimeout, ConnectionError, TooManyRedirects
                if attempt < self.max_retries:
                    wait_sec = self._compute_sleep_seconds(attempt)
                    logger.warning(
                        "Network error (%s) on %s (attempt %d/%d). Retrying in %.1fs...",
                        type(exc).__name__,
                        url,
                        attempt + 1,
                        self.max_retries,
                        wait_sec,
                    )
                    time.sleep(wait_sec)
                else:
                    logger.error(
                        "Exhausted retries after network error (%s) for URL: %s",
                        exc,
                        url,
                    )
                    return None

        return None

    def close(self) -> None:
        """Close the underlying HTTP connection pool."""
        self.session.close()


def fetch_urls_to_jsonl(
    urls: list[str],
    output_path: Path,
    fetcher: Optional[WikiFetcher] = None,
) -> tuple[int, int]:
    """
    Sequentially fetch a list of URLs and write valid records as UTF-8 JSONL.
    Returns (success_count, failed_count).
    """
    own_fetcher = fetcher is None
    active_fetcher = fetcher or WikiFetcher()

    output_path.parent.mkdir(parents=True, exist_ok=True)
    success_count = 0
    failed_count = 0

    try:
        with output_path.open("w", encoding="utf-8") as out_file:
            for raw_url in urls:
                if not raw_url.strip():
                    continue
                record = active_fetcher.fetch(raw_url)
                if record is not None:
                    out_file.write(json.dumps(record, ensure_ascii=False) + "\n")
                    success_count += 1
                else:
                    failed_count += 1
    finally:
        if own_fetcher:
            active_fetcher.close()

    return success_count, failed_count


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Single-threaded Wikipedia fetcher (Stage 1 Raw JSONL)."
    )
    parser.add_argument(
        "--input",
        type=Path,
        required=True,
        help="Path to input .txt file containing one Wikipedia URL per line.",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("data/raw/wiki_raw_sample.jsonl"),
        help="Path to output JSONL file.",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=0,
        help="Optional limit on number of URLs to fetch (0 = fetch all).",
    )
    args = parser.parse_args()

    raw_lines = args.input.read_text(encoding="utf-8").splitlines()
    urls = [line.strip() for line in raw_lines if line.strip()]
    if args.limit > 0:
        urls = urls[: args.limit]

    logger.info("Starting sequential fetch for %d URLs...", len(urls))
    start_time = time.perf_counter()
    ok, fail = fetch_urls_to_jsonl(urls, args.output)
    elapsed = time.perf_counter() - start_time

    logger.info(
        "Done in %.2fs | Success: %d | Failed/Skipped: %d | Output: %s",
        elapsed,
        ok,
        fail,
        args.output,
    )


if __name__ == "__main__":
    main()

