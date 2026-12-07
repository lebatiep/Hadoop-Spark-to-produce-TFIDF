# End-to-End Data Contract & Unified TF-IDF Specification (`T03`)

> **Project:** Distributed Wikipedia Crawler & Merged TF-IDF (`Hadoop HDFS 3.3.6` + `Apache Spark 3.5.1`)  
> **Course:** Distributed Systems — ICT Department, USTH (Lecturer: Dr. Tran Giang Son)  
> **Owner:** Lê Bá Tiệp (`feat/spark` — Team Lead & Spark Core Lead)  
> **Applies To:** All 7 feature branches (`feat/infra`, `feat/crawler`, `feat/parser`, `feat/spark`, `feat/merge`, `feat/ui-fault`, `docs/slides-diagrams`)

---

## 1. Purpose & Global Serialization Rules

This document is the **single source of truth** allowing all 7 team members to develop and test their modules in parallel without integration conflicts or numerical drift.

Every dataset exchanged between pipeline stages **must** obey five global rules:

1. **Format (`JSONL` / JSON Lines):** UTF-8 encoded text where **each line is one complete, valid JSON object** (`json.dumps(payload, ensure_ascii=False)`). Never pretty-print multi-line JSON objects.
2. **Line Endings:** Unix `LF` (`\n`) across all data files, shell scripts, and Spark outputs (enforced via `.gitattributes`).
3. **Full Floating-Point Precision on Disk:** Store all `tf`, `idf`, `tfidf`, `max_tfidf`, and `mean_tfidf` values as raw IEEE-754 `float64` (`double`) numbers in JSONL. Only round values (e.g., to 4 or 6 decimals) in CLI/UI display layers.
4. **Canonical `doc_id` Uniqueness:** `doc_id` is the URL-decoded final Wikipedia slug after resolving HTTP redirects (e.g., `https://en.wikipedia.org/wiki/Apache_Spark` $\rightarrow$ `"Apache_Spark"`). Each `doc_id` must appear **at most once** in a cleaned corpus.
5. **Non-Empty Document Invariant:** Any page whose cleaned `tokens` list is empty (`len(tokens) == 0`) **must be filtered out in Stage 2** before entering HDFS `/data/clean/` so downstream engines never encounter division by zero.

---

## 2. Cluster Endpoints & Storage Paths

Aligned with `infra/docker-compose.yml`, `infra/core-site.xml`, `infra/hdfs-site.xml`, and `scripts/hdfs_manage.sh`:

| Service / Path | URI / Value | Notes |
| :--- | :--- | :--- |
| **HDFS Default FS (RPC)** | `hdfs://namenode:9000` | Configured in `core-site.xml` (`fs.defaultFS`) |
| **HDFS NameNode Web UI** | `http://localhost:9870` | `dfs.replication = 2` across `datanode1`, `datanode2` |
| **Spark Master RPC** | `spark://spark-master:7077` | 3 Spark Workers (`1 Core`, `1 GB RAM` each by default) |
| **Spark Web UIs** | `http://localhost:8080` / `:4040` | `:8080` Master UI, `:4040` Active Application DAG UI |
| **Container Workspace Mount** | `/workspace` | Project root bind-mounted into `spark-master` & workers |
| **Mock Local Test Dataset** | `data/mock/mock_clean_10.jsonl` | 10 real cleaned Wikipedia articles for fast unit tests |
| **Stage 0 (URL Lists)** | `data/urls/urls_<N>.txt` | `urls_50.txt`, `urls_200.txt`, `urls_500.txt`, `urls_1000.txt` |
| **Stage 1 (Raw HTML JSONL)** | `hdfs://namenode:9000/data/raw/` | Local staging: `data/raw/*.jsonl` |
| **Stage 2 (Clean Tokens JSONL)** | `hdfs://namenode:9000/data/clean/` | Local staging: `data/clean/*.jsonl` |
| **Stage 3A (Per-Doc TF-IDF)** | `hdfs://namenode:9000/output/per_doc_tfidf/` | Partitioned JSONL (`part-00000`, `part-00001`, ...) |
| **Stage 3B (Merged TF-IDF)** | `hdfs://namenode:9000/output/merged_tfidf/` | Global merged vocabulary index (`part-*`) |

---

## 3. Pipeline Stage Schemas (Stage 0 $\rightarrow$ Stage 3B)

The schemas below map directly to the domain classes in `diagrams/plantuml/05_class_data_contract.puml`.

```
[Stage 0: urls_*.txt]
       │  (crawler/ — Đoàn Việt)
       ▼
[Stage 1: RawWikiPage JSONL]      --> hdfs://namenode:9000/data/raw/part-*.jsonl
       │  (preprocessor/ — Vũ Huyền)
       ▼
[Stage 2: CleanDocument JSONL]    --> hdfs://namenode:9000/data/clean/part-*.jsonl
       │  (spark_jobs/tfidf_pipeline.py — Tiệp | baseline/ — Trang)
       ▼
[Stage 3A: TermDocTFIDF JSONL]    --> hdfs://namenode:9000/output/per_doc_tfidf/part-*
       │  (spark_jobs/merge_tfidf.py — Trang)
       ▼
[Stage 3B: MergedTermTFIDF JSONL] --> hdfs://namenode:9000/output/merged_tfidf/part-*
       │  (app/search_cli.py & tests/verify_consistency.py — Quang)
       ▼
[Interactive Search & Consistency Verification]
```

---

### Stage 0 — Input URL List (`data/urls/urls_*.txt`)
- **Producer:** Nhật Nguyễn (`docs/slides-diagrams`)
- **Consumer:** Đoàn Việt (`crawler/`)
- **Format:** Plain UTF-8 text file, **one full Wikipedia article URL per line**.
- **Validation Rules:**
  - Strip leading/trailing whitespace, quotes, and stray backslashes.
  - Ignore blank lines and comment lines starting with `#`.
  - Strip URL fragment anchors (`#Section_Name`) before crawling (`urllib.parse.urldefrag`).
  - Exclude non-article namespaces (`Special:`, `Talk:`, `File:`, `Category:`, `Help:`, `Template:`).

**Example (`data/urls/urls_200.txt`):**
```text
https://en.wikipedia.org/wiki/MapReduce
https://en.wikipedia.org/wiki/Apache_Spark
https://en.wikipedia.org/wiki/Apache_Hadoop
```

---

### Stage 1 — Raw Crawled Page (`RawWikiPage` JSONL)
- **Producer:** Đoàn Việt (`crawler/wiki_fetcher.py`, `crawler/distributed_crawler.py`)
- **Consumer:** Vũ Huyền (`preprocessor/html_parser.py`, `preprocessor/tokenizer.py`)
- **HDFS Path:** `hdfs://namenode:9000/data/raw/part-*.jsonl`

| Field | Type | Required | Constraints & Semantics |
| :--- | :--- | :---: | :--- |
| `doc_id` | `string` | Yes | URL-decoded slug from the **final post-redirect** URL (`unquote(path.split("/")[-1])`). Non-empty. |
| `url` | `string` | Yes | Final canonical HTTPS URL without `#fragment`. |
| `status` | `int` | Yes | Must equal `200`. Failed (`404`, `403`, `5xx`) or timed-out URLs are logged and omitted from output JSONL. |
| `html` | `string` | Yes | Raw HTML body string of the Wikipedia page. Non-empty. |

**Single-Line JSONL Sample:**
```json
{"doc_id": "MapReduce", "url": "https://en.wikipedia.org/wiki/MapReduce", "status": 200, "html": "<!DOCTYPE html><html>...<div id=\"mw-content-text\">...</div></html>"}
```

---

### Stage 2 — Cleaned Tokenized Document (`CleanDocument` JSONL)
- **Producer:** Vũ Huyền (`preprocessor/tokenizer.py` $\rightarrow$ `CleanDocument.to_json_line()`)
- **Consumers:** Tiệp (`spark_jobs/tf_stage.py`, `spark_jobs/tfidf_pipeline.py`) & Trang (`baseline/serial_tfidf.py`, `baseline/hadoop_mr/`)
- **HDFS Path:** `hdfs://namenode:9000/data/clean/part-*.jsonl` (Mock sample: `data/mock/mock_clean_10.jsonl`)

| Field | Type | Required | Constraints & Semantics |
| :--- | :--- | :---: | :--- |
| `doc_id` | `string` | Yes | Unique canonical document identifier (primary key of the corpus). |
| `url` | `string` | Yes | Canonical Wikipedia article URL. |
| `total_terms` | `int` | Yes | Exact token count after filtering: **must equal `len(tokens)`** and `total_terms >= 1`. |
| `tokens` | `list[str]` | Yes | Ordered list of cleaned tokens (preserves duplicates so term counts can be aggregated). |

**Mandatory NLP Tokenization Rules (implemented in `WikiHTMLParser` + `WikiTokenizer`):**
1. Extract text strictly from `#mw-content-text .mw-parser-output` (fallback `#mw-content-text`) after decomposing boilerplate selectors (`script`, `style`, `table`, `.infobox`, `.navbox`, `.toc`, `sup.reference`, `.reflist`, `.mw-editsection`, `.catlinks`, `figure`, etc.).
2. Lowercase text and extract alphanumeric runs via regex `r"[a-z0-9]+"`.
3. Keep token `tok` if and only if:
   - `len(tok) >= 2`
   - `not tok.isdigit()` (drops pure numbers like `"2024"`, `"978"`, while keeping alphanumeric tech terms like `"http2"`, `"s3"`, `"utf8"`)
   - `tok not in stopwords` (using the frozen offline file `preprocessor/stopwords.txt`)

**Single-Line JSONL Sample:**
```json
{"doc_id": "MapReduce", "url": "https://en.wikipedia.org/wiki/MapReduce", "total_terms": 2902, "tokens": ["mapreduce", "programming", "model", "associated", "implementation"]}
```

---

### Stage 3A — Per-Document TF-IDF (`TermDocTFIDF` JSONL)
- **Producers:**
  - Tiệp (`spark_jobs/tfidf_pipeline.py` — primary distributed Spark engine)
  - Trang (`baseline/serial_tfidf.py` & `baseline/hadoop_mr/` — baseline engines for speedup & consistency checks)
- **Consumers:**
  - Trang (`spark_jobs/merge_tfidf.py` — aggregates per-doc scores into global merged TF-IDF)
  - Quang (`tests/verify_consistency.py` — asserts `|Spark - Serial| < 1e-6`)
- **HDFS Path:** `hdfs://namenode:9000/output/per_doc_tfidf/`

| Field | Type | Required | Constraints & Semantics |
| :--- | :--- | :---: | :--- |
| `term` | `string` | Yes | Cleaned token $t$ (`len >= 2`, lowercase `[a-z0-9]+`). |
| `doc_id` | `string` | Yes | Document identifier $d$ in which `term` occurs at least once (`count(t, d) >= 1`). |
| `tf` | `float` | Yes | Normalized Term Frequency $\text{TF}(t, d) \in (0.0, 1.0]$. |
| `idf` | `float` | Yes | Natural-log Inverse Document Frequency $\text{IDF}(t) \ge 0.0$. |
| `tfidf` | `float` | Yes | $\text{TF}(t, d) \times \text{IDF}(t) \ge 0.0$ stored at full `float64` precision. |

> **Intermediate Stage Note (`T10` — `spark_jobs/tf_stage.py`):**  
> When `tf_stage.py` is invoked standalone for unit testing or modular inspection, it emits JSONL records with schema:  
> `{"term": "mapreduce", "doc_id": "MapReduce", "count": 120, "total_terms": 2902, "tf": 0.04135079255685734}`  
> Inside `tfidf_pipeline.py` (`T15`), the `tf_stage` RDD transformation feeds directly in-memory (`.cache()`) into the `DF`/`IDF` join without writing intermediate disk files.

**Single-Line JSONL Sample (Stage 3A):**
```json
{"term": "mapreduce", "doc_id": "MapReduce", "tf": 0.04135079255685734, "idf": 0.5108256237659907, "tfidf": 0.02112304352840899}
```

---

### Stage 3B — Global Merged TF-IDF (`MergedTermTFIDF` JSONL)
- **Producer:** Trang (`spark_jobs/merge_tfidf.py`)
- **Consumer:** Quang (`app/search_cli.py`)
- **HDFS Path:** `hdfs://namenode:9000/output/merged_tfidf/`

To merge TF-IDF across all crawled Wikipedia pages into a unified corpus representation, Stage 3B groups all Stage 3A records by `term` across documents and computes global corpus statistics plus a ranked top-document posting list:

| Field | Type | Required | Constraints & Semantics |
| :--- | :--- | :---: | :--- |
| `term` | `string` | Yes | Unique term $t$ in the global corpus vocabulary (primary key). |
| `df` | `int` | Yes | Document Frequency $\text{DF}(t) \ge 1$ (number of distinct `doc_id` containing $t$). |
| `idf` | `float` | Yes | $\ln(N / \text{DF}(t)) \ge 0.0$. Identical across all postings of `term`. |
| `max_tfidf` | `float` | Yes | $\max_{d : t \in d} \text{TF-IDF}(t, d)$ — peak relevance score of `term` across the corpus. |
| `mean_tfidf` | `float` | Yes | $\frac{1}{\text{DF}(t)} \sum_{d : t \in d} \text{TF-IDF}(t, d)$ — average TF-IDF across documents containing `term` (self-contained from Stage 3A without re-broadcasting $N$). |
| `sum_tfidf` | `float` | Optional | $\sum_{d : t \in d} \text{TF-IDF}(t, d)$ — cumulative TF-IDF weight across the corpus (useful for global ranking). |
| `top_docs` | `list[[str, float]]` | Yes | Up to $K = 10$ pairs `[doc_id, tfidf]` sorted by `tfidf` **descending**, tie-broken by `doc_id` **ascending** (`key=lambda x: (-x[1], x[0])`). |

> **Global Ordering:** Stage 3B output partitions are sorted descending by `max_tfidf` (tie-broken ascending by `term`) so CLI/UI inspection immediately surfaces the highest-signal terms.

**Single-Line JSONL Sample (Stage 3B):**
```json
{"term": "mapreduce", "df": 6, "idf": 0.5108256237659907, "max_tfidf": 0.02112304352840899, "mean_tfidf": 0.00841920114502131, "sum_tfidf": 0.05051520687012786, "top_docs": [["MapReduce", 0.02112304352840899], ["Apache_Hadoop", 0.01140291827364512]]}
```

---

## 4. Unified Mathematical Specification & Edge-Case Rules

To guarantee that **Apache Spark** (`Tiệp`), **Serial Python** (`Trang`), and **Hadoop Streaming MapReduce** (`Trang`) produce identical numbers within `< 1e-6`, **all three engines must implement the exact equations below** (no smoothing `+1` inside $\ln$, no base-10 $\log_{10}$):

### 4.1 Equations

1. **Deduplicated Corpus & Total Document Count ($N$):**
   - If Stage 2 input contains duplicate `doc_id` lines (e.g., two input URLs redirected to the same article), deduplicate deterministically by keeping the **first occurrence** per `doc_id` (or `reduceByKey(lambda a, _: a)` in Spark).
   - Let $D$ be the set of unique non-empty documents:
     $$N = |D| \ge 1$$

2. **Term Frequency ($\text{TF}$):**
   - For term $t$ occurring $\text{count}(t, d) \ge 1$ times in document $d$:
     $$\text{TF}(t, d) = \frac{\text{count}(t, d)}{\text{total\_terms}(d)}$$
   - Always compute `total_terms` as `len(tokens)` (and verify `record["total_terms"] == len(record["tokens"])`).

3. **Document Frequency ($\text{DF}$):**
   - Number of distinct documents in $D$ containing term $t$ at least once:
     $$\text{DF}(t) = \left|\{d \in D \mid \text{count}(t, d) \ge 1\}\right|, \quad 1 \le \text{DF}(t) \le N$$

4. **Inverse Document Frequency ($\text{IDF}$):**
   - Natural logarithm (base $e$, Python `math.log`):
     $$\text{IDF}(t) = \ln\left(\frac{N}{\text{DF}(t)}\right) = \texttt{math.log(N / df)}$$

5. **Per-Document TF-IDF Score:**
   $$\text{TF-IDF}(t, d) = \text{TF}(t, d) \times \text{IDF}(t)$$

### 4.2 Edge Cases & Consistency Rules

| Scenario | Required Behavior Across All Engines |
| :--- | :--- |
| **Ubiquitous Term ($\text{DF}(t) = N$)** | $\text{IDF}(t) = \ln(1) = 0.0$ and $\text{TF-IDF}(t, d) = 0.0$. **Do NOT drop zero-score terms** from Stage 3A or Stage 3B; keep them so vocabulary size and `(term, doc_id)` key sets match 100% across engines. |
| **Single-Document Corpus ($N = 1$)** | Every term has $\text{DF}(t) = 1 \implies \text{IDF}(t) = 0.0$, $\text{TF-IDF}(t, d) = 0.0$. Pipeline completes without error. |
| **Empty Token List (`len(tokens) == 0`)** | Filtered out in Stage 2 (and defensively skipped via `filter(lambda d: len(d["tokens"]) > 0)` when reading in Stage 3) so $N$ only counts valid non-empty documents. |
| **Consistency Gate (`tests/verify_consistency.py`)** | Checks: (1) exact set equality of `(term, doc_id)` keys between Spark and Serial outputs, and (2) $\max_{(t,d)} \left|\text{TF-IDF}_{\text{Spark}}(t,d) - \text{TF-IDF}_{\text{Serial}}(t,d)\right| < 10^{-6}$. |

---

## 5. Hand-Calculable End-to-End Toy Walkthrough ($N = 2$)

Every team member can use this 2-document micro-corpus in unit tests (`pytest`) to verify exact numerical behavior.

### Input (Stage 2 — `CleanDocument` JSONL)
```json
{"doc_id": "DocA", "url": "https://en.wikipedia.org/wiki/DocA", "total_terms": 4, "tokens": ["spark", "mapreduce", "spark", "hdfs"]}
{"doc_id": "DocB", "url": "https://en.wikipedia.org/wiki/DocB", "total_terms": 3, "tokens": ["mapreduce", "hdfs", "hadoop"]}
```

### Step-by-Step Calculation ($N = 2$, $\ln(2) \approx 0.6931471805599453$, $\ln(1) = 0.0$)

| `term` | `doc_id` | `count` | `total_terms` | `tf` | `df` | `idf = ln(2 / df)` | `tfidf = tf * idf` |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| `"spark"` | `"DocA"` | 2 | 4 | `0.5` | 1 | `0.6931471805599453` | `0.34657359027997264` |
| `"mapreduce"` | `"DocA"` | 1 | 4 | `0.25` | 2 | `0.0` | `0.0` |
| `"hdfs"` | `"DocA"` | 1 | 4 | `0.25` | 2 | `0.0` | `0.0` |
| `"mapreduce"` | `"DocB"` | 1 | 3 | `0.3333333333333333` | 2 | `0.0` | `0.0` |
| `"hdfs"` | `"DocB"` | 1 | 3 | `0.3333333333333333` | 2 | `0.0` | `0.0` |
| `"hadoop"` | `"DocB"` | 1 | 3 | `0.3333333333333333` | 1 | `0.6931471805599453` | `0.23104906018664842` |

### Expected Output (Stage 3A — `TermDocTFIDF` JSONL)
```json
{"term": "spark", "doc_id": "DocA", "tf": 0.5, "idf": 0.6931471805599453, "tfidf": 0.34657359027997264}
{"term": "hadoop", "doc_id": "DocB", "tf": 0.3333333333333333, "idf": 0.6931471805599453, "tfidf": 0.23104906018664842}
{"term": "mapreduce", "doc_id": "DocA", "tf": 0.25, "idf": 0.0, "tfidf": 0.0}
{"term": "mapreduce", "doc_id": "DocB", "tf": 0.3333333333333333, "idf": 0.0, "tfidf": 0.0}
{"term": "hdfs", "doc_id": "DocA", "tf": 0.25, "idf": 0.0, "tfidf": 0.0}
{"term": "hdfs", "doc_id": "DocB", "tf": 0.3333333333333333, "idf": 0.0, "tfidf": 0.0}
```

### Expected Output (Stage 3B — `MergedTermTFIDF` JSONL)
```json
{"term": "spark", "df": 1, "idf": 0.6931471805599453, "max_tfidf": 0.34657359027997264, "mean_tfidf": 0.34657359027997264, "sum_tfidf": 0.34657359027997264, "top_docs": [["DocA", 0.34657359027997264]]}
{"term": "hadoop", "df": 1, "idf": 0.6931471805599453, "max_tfidf": 0.23104906018664842, "mean_tfidf": 0.23104906018664842, "sum_tfidf": 0.23104906018664842, "top_docs": [["DocB", 0.23104906018664842]]}
{"term": "hdfs", "df": 2, "idf": 0.0, "max_tfidf": 0.0, "mean_tfidf": 0.0, "sum_tfidf": 0.0, "top_docs": [["DocA", 0.0], ["DocB", 0.0]]}
{"term": "mapreduce", "df": 2, "idf": 0.0, "max_tfidf": 0.0, "mean_tfidf": 0.0, "sum_tfidf": 0.0, "top_docs": [["DocA", 0.0], ["DocB", 0.0]]}
```

---

## 6. Module Interface Checklist by Owner

| Branch | Owner | Consumes | Produces | Key Contract Verification |
| :--- | :--- | :--- | :--- | :--- |
| `feat/infra` | Thượng Hải | `infra/*` | Running HDFS (`:9000`) + Spark (`:7077`) | `./scripts/hdfs_manage.sh init` creates `/data` & `/output` |
| `feat/crawler` | Đoàn Việt | `data/urls/urls_*.txt` | Stage 1 `RawWikiPage` JSONL | `status == 200`, redirect-resolved `doc_id`, no `#fragment` |
| `feat/parser` | Vũ Huyền | Stage 1 JSONL | Stage 2 `CleanDocument` JSONL | `total_terms == len(tokens) >= 1`, `[a-z0-9]+`, no pure digits |
| `feat/spark` | Tiệp | Stage 2 JSONL | Stage 3A `TermDocTFIDF` JSONL | `reduceByKey` combiner, `broadcast(N)`, `math.log(N / df)` |
| `feat/merge` | Trang | Stage 2 & Stage 3A JSONL | Stage 3B `MergedTermTFIDF` + Baselines | `top_docs` sorted `(-tfidf, doc_id)`, `mean_tfidf = sum/df` |
| `feat/ui-fault` | Quang | Stage 3A & Stage 3B JSONL | CLI Search + Consistency/Fault Reports | `max_abs_diff < 1e-6` vs. `serial_tfidf.py` |
| `docs/slides-diagrams` | Nhật Nguyễn | All benchmark logs & diagrams | `data/urls/*`, `benchmarks/*`, 20 Slides | Speedup & Efficiency curves match `5_Log_Benchmark` |
