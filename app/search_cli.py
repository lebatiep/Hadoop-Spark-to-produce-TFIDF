"""Search local or HDFS Merged TF-IDF JSONL output."""
import argparse
import json
import subprocess
from pathlib import Path
from urllib.parse import quote


def load_index(source):
    if source.startswith("hdfs://"):
        path = source.rstrip("/") + "/part-*"
        result = subprocess.run(
            ["docker", "exec", "namenode", "hdfs", "dfs", "-cat", path],
            capture_output=True, text=True, encoding="utf-8", check=True,
        )
        lines = result.stdout.splitlines()
    else:
        path = Path(source)
        files = sorted(path.glob("part-*")) if path.is_dir() else [path]
        lines = (line for file in files for line in file.read_text(encoding="utf-8").splitlines())

    index = {}
    for line in lines:
        if not line.strip():
            continue
        row = json.loads(line)
        term = row["term"].casefold()
        if term in index:
            raise ValueError(f"Duplicate term: {term}")
        for position, doc in enumerate(row["top_docs"]):
            if isinstance(doc, dict):
                continue
            if not isinstance(doc, list) or len(doc) != 2:
                raise ValueError(f"Invalid top_docs entry for {term!r}")
            doc_id, tfidf = doc
            if not isinstance(doc_id, str) or not doc_id or type(tfidf) not in (int, float):
                raise ValueError(f"Invalid top_docs entry for {term!r}")
            row["top_docs"][position] = {
                "doc_id": doc_id,
                "tfidf": tfidf,
                "url": "https://en.wikipedia.org/wiki/" + quote(doc_id, safe=""),
            }
        index[term] = row
    if not index:
        raise ValueError("No TF-IDF records found")
    return index


def rank_terms(index, limit):
    return sorted(index.items(), key=lambda item: (-item[1]["max_tfidf"], item[0]))[:limit]


def rank_pages(index, term, limit):
    row = index.get(term.strip().casefold())
    if row is None:
        return []
    return sorted(row["top_docs"], key=lambda doc: (-doc["tfidf"], doc["doc_id"]))[:limit]


def search(index, term, limit):
    if term.strip().casefold() not in index:
        print(f"No matching pages for {term!r}")
        return
    print(f"{'TF-IDF':>12}  PAGE")
    for doc in rank_pages(index, term, limit):
        print(f"{doc['tfidf']:>12.6f}  {doc['doc_id']}  {doc.get('url', '')}".rstrip())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", help="JSONL file, Spark output directory or HDFS output URI")
    parser.add_argument("--limit", type=int, default=10)
    parser.add_argument("action", choices=["top", "search", "interactive"])
    parser.add_argument("term", nargs="?")
    args = parser.parse_args()
    if args.limit < 1:
        parser.error("--limit must be positive")
    if (args.action == "search") != bool(args.term):
        parser.error("search requires a keyword and top takes no keyword")

    try:
        index = load_index(args.source)
        if args.action == "top":
            print(f"{'TERM':<28} {'DF':>6} {'MAX TF-IDF':>12} {'MEAN TF-IDF':>12}")
            for term, row in rank_terms(index, args.limit):
                print(f"{term:<28} {row['df']:>6} {row['max_tfidf']:>12.6f} {row['mean_tfidf']:>12.6f}")
        elif args.action == "search":
            search(index, args.term, args.limit)
        else:
            print(f"Loaded {len(index)} terms. Submit a blank line to exit.")
            while term := input("Keyword> ").strip():
                search(index, term, args.limit)
    except (EOFError, KeyboardInterrupt):
        print()
    except subprocess.CalledProcessError as error:
        parser.exit(1, f"HDFS read failed: {error.stderr.strip()}\n")
    except (OSError, ValueError, TypeError, KeyError, AttributeError) as error:
        parser.exit(1, f"Could not read TF-IDF results: {error}\n")


if __name__ == "__main__":
    main()
