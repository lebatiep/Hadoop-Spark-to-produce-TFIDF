# Core Spark TF-IDF & Global Merger (`feat/spark` — Tiep & `feat/merge` — Trang)

- `tf_stage.py` & `tfidf_pipeline.py` (**Tiep**): RDD/DataFrame DAG with Map-side Combiner (`reduceByKey`), `.cache()`, `sc.broadcast(N)`, and Shuffle Barrier for global `DF(t)` & `IDF(t)`.
- `merge_tfidf.py` (**Trang**): Aggregates per-document scores into global `MergedTermTFIDF` (`df`, `idf`, `max_tfidf`, `mean_tfidf`, `top_docs`) written to `hdfs://namenode:9000/output/merged_tfidf/`.
