# Core Spark Pooled TF-IDF & Global Merger (`feat/spark` — Tiệp & `feat/merge` — Trang)

Implements **Dr. Tran Giang Son's Pooled / Merged-Document TF-IDF** pipeline across `1 Master + 2 Ubuntu Workers`:

- `tf_stage.py` (**Tiệp**): Pools all $N$ deduplicated Wikipedia articles into 1 virtual super-document of total length $L_{\text{total}} = \sum_d |d|$, aggregates global counts $C(t) = \sum_d \text{count}(t, d)$ via Map-side Combiner (`reduceByKey`), and computes $\text{TF}_{\text{merged}}(t) = C(t) / L_{\text{total}}$ ($\sum_{t \in V} \text{TF}_{\text{merged}}(t) = 1.0$).
- `tfidf_pipeline.py` (**Tiệp**): Broadcasts `(N, L_total)` once per Worker (`sc.broadcast`), co-partitions `TF_merged(t)` and document postings in Executor RAM (`.partitionBy(P).cache()`), computes $\text{IDF}(t) = \ln(N / \text{DF}(t))$ across the $N$ distinct articles, and executes Zero-Reshuffle Co-Partitioned Joins for $\text{Merged\_TFIDF}(t) = \text{TF}_{\text{merged}}(t) \times \text{IDF}(t)$ and additive article contributions $\text{doc\_tfidf}(t, d)$.
- `merge_tfidf.py` (**Trang**): Aggregates Stage 3A postings by `term` using bounded `aggregateByKey` (`top_k = 10`) into globally sorted `MergedTermTFIDF` JSONL (`/output/merged_tfidf`).
