# Automated Verification Suite (`tests/`)

Run all unit, integration, and `< 1e-12` numerical oracle consistency tests from the repository root:

```bash
python -m unittest discover -s tests -v
```

- `test_preprocessor.py`: Wikipedia `#mw-content-text` DOM extraction, boilerplate removal, and offline NLP tokenization.
- `test_crawl_to_hdfs.py`: 2-stage redirect deduplication, empty-article filtering, HDFS URI normalization, and Stage 2 $\rightarrow$ Stage 3A handoff.
- `test_tf_stage.py`: Pooled/Merged-Document Term Frequency (`TF = count / L_total`), partition invariance, and global probability-simplex invariant ($\sum_{t \in V} \text{TF}(t) = 1.0$).
- `test_tfidf_pipeline.py`: Co-partitioned `Merged_TF × ln(N / DF)` accuracy (`< 1e-12` vs. serial oracle across 23,477 postings) and additive `sum_d doc_tfidf(t, d) == tfidf(t)` identity.
- `test_merge_tfidf.py`: Stage 3B bounded Top-K `aggregateByKey` merger and direct integration with `search_cli.py` & `web_app.py`.
- `test_search_cli.py` & `test_web_app.py`: Native Ubuntu HDFS CLI resolution, XSS-safe HTML rendering, and Top-K keyword/article ranking.
