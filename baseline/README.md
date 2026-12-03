# Reference Baselines (`feat/merge` — Trang)

- `serial_tfidf.py`: Single-process reference implementation for mathematical consistency verification (`|diff| < 1e-6`).
- `hadoop_mr/`: Traditional 3-Job disk-persisted Hadoop MapReduce pipeline for runtime speedup comparison against Apache Spark.
