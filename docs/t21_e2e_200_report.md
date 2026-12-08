# Task T21 — End-to-End 200-Page Wikipedia Pipeline Execution Report

> **Owner:** Lê Bá Tiệp (`feat/spark` — Spark Core TF-IDF & Tech Lead)  
> **Deliverables:** `scripts/run_pipeline.sh`, `data/urls/urls_200.txt`, Worker-core partition auto-tuning in `spark_jobs/tfidf_pipeline.py`, and verified 200-page corpus results.

---

## 1. One-Command End-to-End Execution

Run from the repository root on Linux / macOS / WSL2 (Docker HDFS + Spark Cluster or Local fallback):

```bash
# Auto-detects Docker HDFS+Spark cluster (or falls back to local partitioned engine)
./scripts/run_pipeline.sh --urls data/urls/urls_200.txt --top 20

# Explicit Docker HDFS + Spark Cluster mode with :4040 Spark DAG UI inspection window
./scripts/run_pipeline.sh --mode cluster --urls data/urls/urls_200.txt --keep-ui-sec 60
```

### Spark Worker-Core Partition Tuning & `:4040` DAG Telemetry
- Implemented `recommend_num_partitions(default_parallelism, requested_partitions, cores_multiplier=2)` in `spark_jobs/tfidf_pipeline.py`.
- Across our Docker cluster (`3 Spark Workers x 1 CPU Core = 3 cores`), the pipeline automatically configures **`6` RDD hash partitions** (`2x` total worker cores) across Stage 3A (`TF` combiner, `term_tf_rdd.partitionBy(6).cache()`, co-partitioned `TF x IDF` join) and Stage 3B (`aggregateByKey`), preventing executor stragglers while avoiding scheduler overhead.
- Active Spark DAG stages, Shuffle read/write metrics, and RDD storage memory (`.cache()`) are exposed on **`http://localhost:4040`** (`--keep-ui-sec` keeps the UI alive after completion for inspection).

---

## 2. Verified 200-Page Wikipedia Corpus Summary (`data/urls/urls_200.txt`)

The `urls_200.txt` dataset spans **5 balanced domains** (40 articles each):
1. Distributed Systems, Cloud & Storage (`MapReduce`, `Apache_Spark`, `Apache_Hadoop`, `Message_Passing_Interface`, `Remote_procedure_call`, `Network_File_System`, `Docker_(software)`, `Raft_(algorithm)`, ...)
2. Artificial Intelligence, Machine Learning & Information Retrieval (`Tf-idf`, `Okapi_BM25`, `Inverted_index`, `PageRank`, `Transformer_(deep_learning_architecture)`, ...)
3. Physics, Quantum Mechanics & Astronomy (`Quantum_mechanics`, `General_relativity`, `Higgs_boson`, `Black_hole`, ...)
4. Molecular Biology, Genetics & Medicine (`CRISPR`, `DNA`, `Messenger_RNA`, `Adenosine_triphosphate`, `Penicillin`, `Polymerase_chain_reaction`, ...)
5. Classical Music & World History (`Classical_music`, `Sonata`, `Symphony`, `Ludwig_van_Beethoven`, `Renaissance`, `Industrial_Revolution`, ...)

### End-to-End Pipeline Metrics ($N = 200$)

| Pipeline Metric | Measured Value | Distributed Systems Significance |
| :--- | :--- | :--- |
| **Input URLs (`urls_200.txt`)** | `200` canonical URLs | 100% HTTP `200 OK`, `0` failed, `0` duplicate `doc_id` |
| **Stage 1 Raw HTML (`urls_200_raw.jsonl`)** | `159.05 MB` (`166,771,284` B) | Full raw Wikipedia HTML fetched via sharded workers |
| **Stage 2 Clean Corpus (`urls_200_clean.jsonl`)** | `7.47 MB` (`7,836,571` B) | **95.30% HTML boilerplate reduction** prior to HDFS/Spark I/O |
| **Total Clean Tokens Mapped** | `705,421` tokens | Input volume to Stage 3A `emit_term_occurrences` |
| **Stage 3A Unique `(term, doc_id)` Records** | `274,854` records (`35.93 MB`) | **61.04% Map-side Combiner reduction** (`reduceByKey`) |
| **Stage 3B Global Merged Vocabulary (`|V|`)** | `47,808` distinct terms (`14.20 MB`) | Aggregated via bounded top-$K$ (`K=10`) `aggregateByKey` |
| **Serial Consistency (`max |Spark - Serial|`)** | `0.000e+00` (`< 1e-12`) | Exact key-set & IEEE-754 `float64` match (`PASS < 1e-6`) |

---

## 3. Top-20 Global Merged TF-IDF Terms Across 200 Wikipedia Articles (Stage 3B)

Ranked descending by `max_tfidf` (`IDF(t) = ln(200 / DF(t))`):

| Rank | `term` | `df` | `idf` | `max_tfidf` | `mean_tfidf` | `sum_tfidf` | Top Representative Article (`doc_id`) |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :--- |
| 1 | `mpi` | 2 | `4.605170` | `0.406866` | `0.204938` | `0.409876` | `Message_Passing_Interface` |
| 2 | `docker` | 7 | `3.352407` | `0.328725` | `0.051545` | `0.360817` | `Docker_(software)` |
| 3 | `flink` | 5 | `3.688879` | `0.260391` | `0.054714` | `0.273568` | `Apache_Flink` |
| 4 | `grpc` | 5 | `3.688879` | `0.251851` | `0.054453` | `0.272264` | `GRPC` |
| 5 | `sonata` | 17 | `2.465104` | `0.251780` | `0.018579` | `0.315845` | `Sonata` |
| 6 | `hbase` | 7 | `3.352407` | `0.233211` | `0.039396` | `0.275770` | `Apache_HBase` |
| 7 | `bm25` | 3 | `4.199705` | `0.217226` | `0.074965` | `0.224895` | `Okapi_BM25` |
| 8 | `pagerank` | 5 | `3.688879` | `0.215671` | `0.045139` | `0.225693` | `PageRank` |
| 9 | `ceph` | 4 | `3.912023` | `0.205125` | `0.056541` | `0.226162` | `Ceph_(software)` |
| 10 | `atp` | 12 | `2.813411` | `0.198942` | `0.033491` | `0.401887` | `Adenosine_triphosphate` |
| 11 | `inverted` | 10 | `2.995732` | `0.197608` | `0.022098` | `0.220984` | `Inverted_index` |
| 12 | `zookeeper` | 5 | `3.688879` | `0.194152` | `0.043244` | `0.216220` | `Apache_ZooKeeper` |
| 13 | `penicillin` | 8 | `3.218876` | `0.188569` | `0.026061` | `0.208484` | `Penicillin` |
| 14 | `nfs` | 4 | `3.912023` | `0.187601` | `0.052613` | `0.210451` | `Network_File_System` |
| 15 | `rpc` | 5 | `3.688879` | `0.184444` | `0.063134` | `0.315671` | `Remote_procedure_call` |
| 16 | `pcr` | 7 | `3.352407` | `0.175495` | `0.027627` | `0.193389` | `Polymerase_chain_reaction` |
| 17 | `cosine` | 7 | `3.352407` | `0.175369` | `0.029148` | `0.204035` | `Cosine_similarity` |
| 18 | `kafka` | 8 | `3.218876` | `0.173805` | `0.024841` | `0.198727` | `Apache_Kafka` |
| 19 | `spark` | 13 | `2.733368` | `0.173411` | `0.016051` | `0.208663` | `Apache_Spark` |
| 20 | `higgs` | 4 | `3.912023` | `0.173393` | `0.056662` | `0.226650` | `Higgs_boson` |
