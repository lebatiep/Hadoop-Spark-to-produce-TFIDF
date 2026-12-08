#!/usr/bin/env python3
"""
Generate 4 balanced Wikipedia URL datasets (50, 200, 500, 1000 pages)
"""

import time
import urllib.parse
from pathlib import Path
import requests

API_URL = "https://en.wikipedia.org/w/api.php"
USER_AGENT = "USTH-DS-Group7-TFIDF/1.0 (https://github.com/lebatiep/Hadoop-Spark-to-produce-TFIDF)"

# Core articles pinned to CS/AI topic for clean Search CLI demo
SEED_CS = [
    "MapReduce", "Apache Spark", "Apache Hadoop", "Distributed computing",
    "Tf–idf", "Hadoop Distributed File System", "Artificial intelligence",
    "Machine learning", "Deep learning", "Large language model",
]

TOPICS = {
    "cs_ai": ["Category:Distributed computing", "Category:Artificial intelligence"],
    "physics": ["Category:Quantum mechanics", "Category:Astrophysics"],
    "biomed": ["Category:Molecular biology", "Category:Genetics"],
    "history": ["Category:World War II", "Category:Ancient Rome"],
    "music": ["Category:Classical music", "Category:Musical instruments"],
}

SIZES = [50, 200, 500, 1000]
BAD_PREFIXES = ("list of ", "outline of ", "index of ", "glossary of ", "timeline of ")


def to_clean_url(title: str):
    """Filter out non-article pages and return a normalized Wikipedia URL."""
    lower = title.lower()
    if not title or ":" in title or "(disambiguation)" in lower or lower.startswith(BAD_PREFIXES):
        return None
    slug = urllib.parse.quote(title.replace(" ", "_"), safe="/:_()–-")
    return f"https://en.wikipedia.org/wiki/{slug}".split("#")[0]


def get_members(session: requests.Session, category: str, cmtype: str) -> list:
    """Query Wikipedia API for pages or subcategories inside a category."""
    params = {
        "action": "query",
        "list": "categorymembers",
        "cmtitle": category,
        "cmtype": cmtype,
        "cmlimit": 250,
        "format": "json",
    }
    resp = session.get(API_URL, params=params, timeout=15)
    resp.raise_for_status()
    return resp.json().get("query", {}).get("categorymembers", [])


def collect_urls(session: requests.Session, cats: list, target: int, seen: set, seeds=None) -> list:
    """Collect 'target' unique article URLs for one topic using BFS."""
    urls = []
    for title in (seeds or []):
        url = to_clean_url(title)
        if url and url not in seen:
            seen.add(url)
            urls.append(url)

    queue, visited = list(cats), set(cats)
    while queue and len(urls) < target:
        cat = queue.pop(0)
        try:
            for item in get_members(session, cat, "page"):
                if item.get("ns") == 0:  # Main Wikipedia article namespace
                    url = to_clean_url(item.get("title", ""))
                    if url and url not in seen:
                        seen.add(url)
                        urls.append(url)
                        if len(urls) == target:
                            break

            if len(urls) < target:
                for sub in get_members(session, cat, "subcat")[:15]:
                    sub_title = sub.get("title", "")
                    if sub_title and sub_title not in visited:
                        visited.add(sub_title)
                        queue.append(sub_title)
            time.sleep(0.15)  # Respect Wikipedia API rate limit
        except requests.RequestException as e:
            print(f"[WARN] Error at {cat}: {e}")
            time.sleep(1.0)

    return urls


def main():
    out_dir = Path("data/urls")
    out_dir.mkdir(parents=True, exist_ok=True)

    session = requests.Session()
    session.headers.update({"User-Agent": USER_AGENT})

    seen = set()
    buckets = {
        topic: collect_urls(session, cats, target=200, seen=seen, seeds=SEED_CS if topic == "cs_ai" else None)
        for topic, cats in TOPICS.items()
    }

    for size in SIZES:
        per_topic = size // len(TOPICS)
        batch = [url for topic in TOPICS for url in buckets[topic][:per_topic]]
        out_path = out_dir / f"urls_{size}.txt"
        with out_path.open("w", encoding="utf-8", newline="\n") as f:
            f.write("\n".join(batch) + "\n")
        print(f"[SAVED] {out_path} ({len(batch)} URLs)")


if __name__ == "__main__":
    main()