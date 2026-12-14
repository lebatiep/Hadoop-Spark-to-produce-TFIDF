# End-to-End Distributed Ingestion Pipeline (`feat/crawler` — Đoàn Việt & `feat/infra` — Thượng Hải)

`pipeline/crawl_to_hdfs.py` connects `crawler/` + `preprocessor/` to crawl sharded Wikipedia URLs in parallel across Spark Worker Executors (`--mode spark`) or local worker threads (`--mode thread`), strip `-95.3%` HTML boilerplate offline, deduplicate canonical post-redirect `doc_id`s, and persist Stage 2 `CleanDocument` JSONL directly to `hdfs://master-node:9000/data/clean/` (`Replication = 2`).
