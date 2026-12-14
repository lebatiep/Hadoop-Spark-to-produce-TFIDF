# Search CLI & Web UI (`feat/ui-fault` — Quang)

Interactive keyword search and global ranking explorer for Stage 3B `MergedTermTFIDF` JSONL outputs (local file, Spark output directory, or live multi-host HDFS URI).

## 1. Search CLI (`app/search_cli.py`)

```bash
# Inspect Top-10 terms ranked by Merged TF-IDF (TF_merged * IDF) from multi-host HDFS:
python3 -m app.search_cli hdfs://master-node:9000/output/merged_tfidf --limit 10 top

# Look up Top-10 contributing Wikipedia articles for a keyword:
python3 -m app.search_cli hdfs://master-node:9000/output/merged_tfidf search spark

# Local sample quick test:
python -m app.search_cli data/mock/mock_merged_tfidf.jsonl --limit 5 top
```

`resolve_hdfs_cat_command()` automatically prefers native Ubuntu `/opt/hadoop/bin/hdfs dfs -cat` on multi-host clusters and falls back to `docker exec namenode hdfs dfs -cat` on single-host Docker setups.

## 2. Web Search UI (`app/web_app.py` — `:8765`)

```bash
# Serve live Merged TF-IDF index from multi-host HDFS:
python3 -m app.web_app --source hdfs://master-node:9000/output/merged_tfidf --port 8765

# Or browse local mock fixture:
python -m app.web_app
```

Open http://127.0.0.1:8765 to explore the global **Merged TF-IDF** & **Merged TF** table and click directly through to the Top-10 contributing Wikipedia articles for any term.
