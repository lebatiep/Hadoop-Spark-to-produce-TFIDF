# Search CLI

Run from the repository root with Python 3.

    python -m app.search_cli data/mock/mock_merged_tfidf.jsonl --limit 5 top
    python -m app.search_cli data/mock/mock_merged_tfidf.jsonl search spark

The sample is synthetic. The CLI reads one JSON object per term with
`term`, `df`, `idf`, `max_tfidf`, `mean_tfidf`, and `top_docs`. Stage 3B
stores `top_docs` as `[doc_id, tfidf]` pairs. The app builds English Wikipedia
links from those IDs and still accepts older fixtures with document objects.
Top terms are ranked by maximum TF-IDF. Keyword search is case-insensitive and
ranks pages by TF-IDF.

The source can also be a directory with Spark `part-*` JSONL files.
With the project's Docker HDFS cluster running, use:

    python -m app.search_cli hdfs://namenode:9000/output/merged_tfidf search spark

The CLI reads Spark part files through `docker exec namenode hdfs dfs -cat`.

For repeated demo queries, replace `search spark` with `interactive`.
This loads the HDFS output once at startup. Measure initial load and
interactive query latency separately. Restart the session after refreshing
the Spark output.

## Web UI (T16)

    python -m app.web_app

Open http://127.0.0.1:8765 to browse the bundled sample. Select a keyword
in the ranking or enter it in the search box. Use Top K to control the
maximum number of rows shown in each table.

Pass `--source path/to/output` to open a local JSONL file or Spark output
directory. To open the Merged TF-IDF output from HDFS:

    python -m app.web_app --source hdfs://namenode:9000/output/merged_tfidf

The server binds to localhost and loads the index once at startup. Restart
the server after refreshing the Spark output.
