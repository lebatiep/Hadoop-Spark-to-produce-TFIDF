# Task T10 — Distributed Pooled Term Frequency (`TF`) & Map-Side Combiner Technical Report

> **Project:** Distributed Wikipedia Crawler & Merged TF-IDF (`Hadoop HDFS 3.3.6` + `Apache Spark 3.5.1`)  
> **Course:** Distributed Systems — ICT Department, USTH (Lecturer: Dr. Tran Giang Son)  
> **Owner:** Lê Bá Tiệp (`feat/spark` — Team Lead & Spark Core TF-IDF Lead)  
> **Deliverables:** `spark_jobs/tf_stage.py`, `tests/test_tf_stage.py`, in-memory RDD chaining API (`load_deduplicated_docs_rdd`, `compute_corpus_stats`, `compute_tf_rdd`) for Stage 3A (`T15`), and verified Map-side Combiner shuffle-reduction metrics.

---

## 1. Objective & Pooled-Document TF Specification ("What & Why")

Following **Dr. Tran Giang Son's Pooled / Merged-Document Term Frequency specification**, instead of computing isolated per-document $\text{TF}(t, d) = \text{count}(t, d) / |d|$ (which artificially inflates words appearing in very short Wikipedia stubs), all $N$ valid cleaned documents in the corpus are **pooled into 1 virtual super-document** of total length $L_{\text{total}}$:

$$L_{\text{total}} = \sum_{d=1}^{N} \text{total\_terms}(d), \qquad C(t) = \sum_{d=1}^{N} \text{count}(t \in d), \qquad \text{TF}_{\text{merged}}(t) = \frac{C(t)}{L_{\text{total}}}$$

**Task T10 (`spark_jobs/tf_stage.py`)** implements this distributed pooling in a single in-memory PySpark stage without intermediate HDFS disk writes:
1. **Single-Pass Corpus Statistics (`compute_corpus_stats`)**: Computes $(N, L_{\text{total}})$ in one distributed `treeAggregate`/`reduce` pass over the cached deduplicated corpus RDD, ready for `sc.broadcast((N, L_total))`.
2. **Per-Document Pre-Aggregation + Map-Side Combiner (`Counter` + `reduceByKey`)**: Pre-aggregates repeated tokens inside each document via `Counter(tokens)` and sums counts across documents in Executor RAM (`ExternalAppendOnlyMap`) before shuffling across Tailscale VPN, compressing raw token streams by **79.6% – 88.4%**.
3. **Global Probability-Simplex Guarantee**: Every corpus satisfies $\sum_{t \in V} \text{TF}_{\text{merged}}(t) = 1.0$ within `< 1e-12` IEEE-754 `float64` precision.
4. **Zero-Disk Chaining into Stage 3A (`T15`)**: Feeds `compute_tf_rdd()` directly into `.partitionBy(P).cache()` inside `spark_jobs/tfidf_pipeline.py` for Zero-Reshuffle Co-Partitioned Join with `IDF(t) = ln(N / DF(t))`.

---

## 2. PySpark RDD DAG Architecture (`spark_jobs/tf_stage.py`)

```text
HDFS /data/clean/part-*.jsonl (Mirrored Rep=2 on worker-trang & worker-hai)
  │  sc.textFile(input_path, minPartitions=P)
  ▼
raw_lines_rdd       : RDD[str]
  │  flatMap(parse_clean_doc_line)           [Drops malformed JSON & len(tokens) == 0]
  ▼
parsed_docs_rdd     : RDD[(doc_id, list[str])]
  │  reduceByKey(keep_first_doc, P)          [Guarantees unique canonical doc_id]
  ▼
dedup_docs_rdd      : RDD[(doc_id, tokens)]  ──► .cache() ──► compute_corpus_stats() -> (N, L_total)
  │  flatMap(emit_term_occurrences)          [Emits (term, count_in_doc) via Counter(tokens)]
  ▼
doc_term_counts_rdd : RDD[(term, int)]
  │  reduceByKey(operator.add, P)            [Map-side Combiner in RAM + Global Sum C(t)]
  ▼
global_counts_rdd   : RDD[(term, C(t))]
  │  map(build_tf_record, bcast(L_total))    [TF_merged(t) = float(C(t)) / float(L_total)]
  ▼
tf_rdd              : RDD[(term, C(t), L_total, tf_merged)]
```

### Standalone JSONL Inspection Schema (`TFRecord`)
When executed standalone with `--output`, `tf_stage.py` emits 4-field JSONL lines at full IEEE-754 `float64` precision:
```json
{"term": "ai", "count": 549, "total_terms": 66153, "tf": 0.008298943358577842}
```

---

## 3. Execution Commands (Multi-Host Ubuntu Cluster & Local Verification)

```bash
# 1. Built-in N=2, L=7 Pooled Toy Walkthrough + 10-article mock corpus self-test
python -m spark_jobs.tf_stage --self-test

# 2. Automated unit test suite (edge cases, partition invariance, global simplex sum == 1.0)
python -m unittest tests.test_tf_stage -v

# 3. Distributed PySpark execution on the 1 Master + 2 Ubuntu Workers cluster
/opt/spark/bin/spark-submit \
  --master spark://master-node:7077 \
  /opt/DS_Hadoop_Spark_TFIDF/spark_jobs/tf_stage.py \
  --input hdfs://master-node:9000/data/clean \
  --output hdfs://master-node:9000/output/tf_stage_debug \
  --partitions 8 \
  --top 15 \
  --overwrite
```

---

## 4. Verified Experimental Results & Combiner Reduction Metrics

| Dataset | Unique Docs ($N$) | Pooled Corpus Tokens ($L_{\text{total}}$) | Distinct Pooled Terms ($|V|$) | Total Combiner Compression | Global Simplex Error $\left|\sum_{t \in V} \text{TF}_{\text{merged}}(t) - 1\right|$ |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **Data Contract Toy Corpus** (`N=2`) | `2` | `7` | `4` | `42.86%` | `0.00e+00` (`< 1e-15`) |
| **Mock Wikipedia Corpus** (`mock_clean_10.jsonl`) | `10` | `66,153` | `13,476` | **`79.63%`** | `< 1e-12` (`PASS`) |
| **Live 200-URL Cluster Corpus** (`urls_200.txt`) | `198` | `224,967` | `26,055` | **`88.42%`** | `< 1e-12` (`PASS`) |

### Top-10 Pooled TF Terms on `data/mock/mock_clean_10.jsonl` ($N = 10, L_{\text{total}} = 66{,}153$)

| Rank | `term` | Global `count` | `total_terms` ($L_{\text{total}}$) | `tf = count / L_total` |
| :---: | :--- | :---: | :---: | :---: |
| 1 | `ai` | `549` | `66,153` | `0.008299` |
| 2 | `learning` | `480` | `66,153` | `0.007256` |
| 3 | `data` | `400` | `66,153` | `0.006047` |
| 4 | `system` | `322` | `66,153` | `0.004867` |
| 5 | `systems` | `320` | `66,153` | `0.004837` |
| 6 | `crispr` | `288` | `66,153` | `0.004354` |
| 7 | `quantum` | `285` | `66,153` | `0.004308` |
| 8 | `used` | `278` | `66,153` | `0.004202` |
| 9 | `model` | `269` | `66,153` | `0.004066` |
| 10 | `music` | `261` | `66,153` | `0.003945` |

> **Why Stage 3A (`tfidf_pipeline.py`) Keeps Document Boundaries for `DF(t)`:** Notice that ubiquitous cross-article words (`used`, `system`, `data`) have high pooled counts alongside domain-specific terms (`ai`, `crispr`, `quantum`). Multiplying $\text{TF}_{\text{merged}}(t)$ by $\text{IDF}(t) = \ln(N / \text{DF}(t))$ in Stage 3A penalizes ubiquitous words (`DF = 10` $\implies$ `IDF = 0.0`) while elevating discriminative corpus topics (`#1 ai`, `#2 crispr`, `#3 cas`, `#4 quantum`, `#5 music`).
