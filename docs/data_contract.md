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
| **Spark Master RPC** | `spark://spark-master:7077` | 2 Spark Workers (`1Master + 2Workers` Ubuntu/Docker cluster) |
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

### Stage 3A — Pooled/Merged-TF × Corpus-IDF Postings (`TermDocTFIDF` JSONL)
- **Producer:** Tiệp (`spark_jobs/tfidf_pipeline.py` — primary distributed Spark engine)
- **Consumer:** Trang (`spark_jobs/merge_tfidf.py` — aggregates document postings into global `MergedTermTFIDF`)
- **HDFS Path:** `hdfs://namenode:9000/output/per_doc_tfidf/`

Following **Dr. Tran Giang Son's Pooled / Merged-Document TF specification**, all $N$ valid cleaned documents are pooled into 1 virtual super-document of total length $L_{\text{total}} = \sum_{d \in D} \text{total\_terms}(d)$ to compute global $\text{TF}_{\text{merged}}(t) = \frac{\sum_d \text{count}(t, d)}{L_{\text{total}}}$, while preserving document boundaries across the $N$ Wikipedia articles for $\text{DF}(t)$, $\text{IDF}(t) = \ln(N / \text{DF}(t))$, and additive per-article contribution $\text{doc\_tfidf}(t, d)$:

| Field | Type | Required | Constraints & Semantics |
| :--- | :--- | :---: | :--- |
| `term` | `string` | Yes | Cleaned token $t$ (`len >= 2`, lowercase `[a-z0-9]+`). |
| `doc_id` | `string` | Yes | Document identifier $d$ in which `term` occurs at least once (`doc_count >= 1`). |
| `doc_count` | `int` | Yes | Occurrences of `term` inside document `doc_id` (`count(t, d) >= 1`). |
| `count` | `int` | Yes | Pooled corpus occurrences $C(t) = \sum_{d \in D} \text{count}(t, d) \ge 1$. |
| `total_terms` | `int` | Yes | Total pooled corpus token count $L_{\text{total}} = \sum_{d \in D} \text{total\_terms}(d) \ge 1$. |
| `tf` | `float` | Yes | Pooled/Merged Term Frequency $\text{TF}_{\text{merged}}(t) = C(t) / L_{\text{total}} \in (0.0, 1.0]$. |
| `df` | `int` | Yes | Document Frequency $\text{DF}(t) \in [1, N]$. |
| `idf` | `float` | Yes | Natural-log Inverse Document Frequency $\text{IDF}(t) = \ln(N / \text{DF}(t)) \ge 0.0$. |
| `tfidf` | `float` | Yes | Global Merged TF-IDF $\text{TF}_{\text{merged}}(t) \times \text{IDF}(t) \ge 0.0$ (`float64`). |
| `doc_tfidf` | `float` | Yes | Additive article contribution $\frac{\text{doc\_count}}{L_{\text{total}}} \times \text{IDF}(t)$ ($\sum_d \text{doc\_tfidf}(t, d) = \text{tfidf}$). |

> **Intermediate Stage Note (`T10` — `spark_jobs/tf_stage.py`):**  
> When `tf_stage.py` is invoked standalone for unit testing or modular inspection, it pools all documents into 1 virtual corpus and emits JSONL records with schema:  
> `{"term": "ai", "count": 549, "total_terms": 66153, "tf": 0.008298943358577842}`  
> Inside `tfidf_pipeline.py` (`T15`), the `tf_stage` RDD transformation feeds directly in-memory (`.partitionBy(P).cache()`) into the `DF`/`IDF` co-partitioned join without writing intermediate disk files.

**Single-Line JSONL Sample (Stage 3A):**
```json
{"term": "ai", "doc_id": "Artificial_intelligence", "doc_count": 474, "count": 549, "total_terms": 66153, "tf": 0.008298943358577842, "df": 2, "idf": 1.6094379124341003, "tfidf": 0.013356634144380904, "doc_tfidf": 0.011531943774386617}
```

---

### Stage 3B — Global Merged TF-IDF (`MergedTermTFIDF` JSONL)
- **Producer:** Trang (`spark_jobs/merge_tfidf.py`)
- **Consumers:** Quang (`app/search_cli.py`, `app/web_app.py`)
- **HDFS Path:** `hdfs://namenode:9000/output/merged_tfidf/`

Stage 3B aggregates all Stage 3A postings by `term` using a bounded `aggregateByKey` combiner (keeping only the Top-$K=10$ contributing Wikipedia pages per term) to emit one globally ranked record per vocabulary term:

| Field | Type | Required | Constraints & Semantics |
| :--- | :--- | :---: | :--- |
| `term` | `string` | Yes | Unique term $t$ in the global corpus vocabulary (primary key). |
| `count` | `int` | Yes | Total occurrences $C(t) = \sum_{d \in D} \text{count}(t, d)$ across the pooled corpus. |
| `total_terms` | `int` | Yes | Total pooled corpus length $L_{\text{total}} = \sum_{d \in D} \text{total\_terms}(d)$. |
| `tf` | `float` | Yes | Pooled/Merged Term Frequency $\text{TF}_{\text{merged}}(t) = \texttt{count / total\_terms}$ ($\sum_{t \in V} \text{tf} = 1.0$). |
| `df` | `int` | Yes | Document Frequency $\text{DF}(t) \ge 1$ (number of distinct `doc_id` containing $t$). |
| `idf` | `float` | Yes | $\ln(N / \text{DF}(t)) \ge 0.0$. Identical across all postings of `term`. |
| `tfidf` | `float` | Yes | **Primary ranking score:** $\text{Merged\_TFIDF}(t) = \text{TF}_{\text{merged}}(t) \times \text{IDF}(t)$. |
| `max_tfidf` | `float` | Yes | $\max_{d : t \in d} \text{doc\_tfidf}(t, d)$ — largest single-article contribution (retained for legacy fallback). |
| `mean_tfidf` | `float` | Yes | $\frac{1}{\text{DF}(t)} \text{Merged\_TFIDF}(t)$ — average article contribution across $\text{DF}(t)$ pages. |
| `sum_tfidf` | `float` | Yes | $\sum_{d : t \in d} \text{doc\_tfidf}(t, d) = \text{tfidf}$ — equals `tfidf` up to floating-point precision. |
| `top_docs` | `list[[str, float]]` | Yes | Up to $K = 10$ pairs `[doc_id, doc_tfidf]` sorted by `doc_tfidf` **descending**, tie-broken by `doc_id` **ascending** (`key=lambda x: (-x[1], x[0])`). |

> **Global Ordering:** Stage 3B output is sorted descending by `tfidf` (`Merged_TF × IDF`, tie-broken ascending by `term`) so CLI/Web UI immediately surfaces the most characteristic terms of the crawled corpus.

**Single-Line JSONL Sample (Stage 3B):**
```json
{"term": "crispr", "count": 288, "total_terms": 66153, "tf": 0.004353544056958868, "df": 1, "idf": 2.302585092994046, "tfidf": 0.010024406875700797, "max_tfidf": 0.010024406875700797, "mean_tfidf": 0.010024406875700797, "sum_tfidf": 0.010024406875700797, "top_docs": [["CRISPR", 0.010024406875700797]]}
```

---

## 4. Unified Mathematical Specification & Edge-Case Rules

All Spark stages and verification tests implement **Dr. Tran Giang Son's Pooled / Merged-Document TF-IDF equations** below (no smoothing `+1` inside $\ln$, no base-10 $\log_{10}$):

### 4.1 Equations

1. **Deduplicated Corpus, Document Count ($N$), & Pooled Super-Document Length ($L_{\text{total}}$):**
   - If Stage 2 input contains duplicate `doc_id` lines (e.g., two input URLs redirected to the same article), deduplicate deterministically by keeping the **first occurrence** per `doc_id` (`reduceByKey(keep_first_doc)` in Spark).
   - Let $D$ be the set of unique non-empty documents:
     $$N = |D| \ge 1, \qquad L_{\text{total}} = \sum_{d \in D} \text{total\_terms}(d) \ge 1$$

2. **Pooled / Merged-Document Term Frequency ($\text{TF}_{\text{merged}}$):**
   - All $N$ documents are concatenated into 1 virtual document of length $L_{\text{total}}$. For term $t$ with global count $C(t) = \sum_{d \in D} \text{count}(t, d) \ge 1$:
     $$\text{TF}_{\text{merged}}(t) = \frac{C(t)}{L_{\text{total}}} = \frac{\sum_{d \in D} \text{count}(t, d)}{\sum_{d \in D} \text{total\_terms}(d)}, \qquad \sum_{t \in V} \text{TF}_{\text{merged}}(t) = 1.0$$

3. **Document Frequency ($\text{DF}$):**
   - Number of distinct documents in $D$ containing term $t$ at least once:
     $$\text{DF}(t) = \left|\{d \in D \mid \text{count}(t, d) \ge 1\}\right|, \quad 1 \le \text{DF}(t) \le N$$

4. **Inverse Document Frequency ($\text{IDF}$):**
   - Natural logarithm (base $e$, Python `math.log`):
     $$\text{IDF}(t) = \ln\left(\frac{N}{\text{DF}(t)}\right) = \texttt{math.log(N / df)}$$

5. **Global Merged TF-IDF Score & Additive Per-Article Contribution:**
   $$\text{Merged\_TFIDF}(t) = \text{TF}_{\text{merged}}(t) \times \text{IDF}(t) = \sum_{d \in D} \underbrace{\left(\frac{\text{count}(t, d)}{L_{\text{total}}} \times \text{IDF}(t)\right)}_{\text{doc\_tfidf}(t, d)}$$

### 4.2 Edge Cases & Consistency Rules

| Scenario | Required Behavior Across All Modules |
| :--- | :--- |
| **Ubiquitous Term ($\text{DF}(t) = N$)** | $\text{IDF}(t) = \ln(1) = 0.0$ and $\text{Merged\_TFIDF}(t) = 0.0$. **Do NOT drop zero-score terms** from Stage 3A or Stage 3B; keep them so $\sum_{t \in V} \text{TF}_{\text{merged}}(t) = 1.0$ and vocabulary sets match 100%. |
| **Single-Document Corpus ($N = 1$)** | Every term has $\text{DF}(t) = 1 \implies \text{IDF}(t) = 0.0$, $\text{Merged\_TFIDF}(t) = 0.0$. Pipeline completes without error. |
| **Empty Token List (`len(tokens) == 0`)** | Filtered out in Stage 2 (and defensively skipped when reading in Stage 3) so $N$ and $L_{\text{total}}$ only count valid non-empty documents. |
| **Oracle Consistency Gate (`tests/test_tfidf_pipeline.py`)** | Checks: (1) exact set equality of `(term, doc_id)` postings and vocabulary $V$, and (2) $\max_{t} \left|\text{TF-IDF}_{\text{Spark}}(t) - \text{TF-IDF}_{\text{Serial}}(t)\right| < 10^{-12}$. |

---

## 5. Hand-Calculable End-to-End Toy Walkthrough ($N = 2, L_{\text{total}} = 7$)

Every team member can use this 2-document micro-corpus in unit tests to verify exact numerical behavior.

### Input (Stage 2 — `CleanDocument` JSONL)
```json
{"doc_id": "DocA", "url": "https://en.wikipedia.org/wiki/DocA", "total_terms": 4, "tokens": ["spark", "mapreduce", "spark", "hdfs"]}
{"doc_id": "DocB", "url": "https://en.wikipedia.org/wiki/DocB", "total_terms": 3, "tokens": ["mapreduce", "hdfs", "hadoop"]}
```

### Step-by-Step Pooled Calculation ($N = 2$, $L_{\text{total}} = 4 + 3 = 7$, $\ln(2) \approx 0.6931471805599453$, $\ln(1) = 0.0$)

| `term` | Pooled `count` | `total_terms` ($L_{\text{total}}$) | `tf = count / 7` | `df` | `idf = ln(2 / df)` | `tfidf = tf * idf` | `top_docs` (`[doc_id, doc_tfidf]`) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| `"spark"` | 2 | 7 | `2/7 ≈ 0.2857142857142857` | 1 | `0.6931471805599453` | `0.1980420515885558` | `[["DocA", 0.1980420515885558]]` |
| `"hadoop"` | 1 | 7 | `1/7 ≈ 0.14285714285714285` | 1 | `0.6931471805599453` | `0.0990210257942779` | `[["DocB", 0.0990210257942779]]` |
| `"hdfs"` | 2 | 7 | `2/7 ≈ 0.2857142857142857` | 2 | `0.0` | `0.0` | `[["DocA", 0.0], ["DocB", 0.0]]` |
| `"mapreduce"` | 2 | 7 | `2/7 ≈ 0.2857142857142857` | 2 | `0.0` | `0.0` | `[["DocA", 0.0], ["DocB", 0.0]]` |

*(Check: $\sum_{t \in V} \text{TF}_{\text{merged}}(t) = \frac{2 + 1 + 2 + 2}{7} = \frac{7}{7} = 1.0$.)*

### Expected Output (Stage 3B — `MergedTermTFIDF` JSONL)
```json
{"term": "spark", "count": 2, "total_terms": 7, "tf": 0.2857142857142857, "df": 1, "idf": 0.6931471805599453, "tfidf": 0.1980420515885558, "max_tfidf": 0.1980420515885558, "mean_tfidf": 0.1980420515885558, "sum_tfidf": 0.1980420515885558, "top_docs": [["DocA", 0.1980420515885558]]}
{"term": "hadoop", "count": 1, "total_terms": 7, "tf": 0.14285714285714285, "df": 1, "idf": 0.6931471805599453, "tfidf": 0.0990210257942779, "max_tfidf": 0.0990210257942779, "mean_tfidf": 0.0990210257942779, "sum_tfidf": 0.0990210257942779, "top_docs": [["DocB", 0.0990210257942779]]}
{"term": "hdfs", "count": 2, "total_terms": 7, "tf": 0.2857142857142857, "df": 2, "idf": 0.0, "tfidf": 0.0, "max_tfidf": 0.0, "mean_tfidf": 0.0, "sum_tfidf": 0.0, "top_docs": [["DocA", 0.0], ["DocB", 0.0]]}
{"term": "mapreduce", "count": 2, "total_terms": 7, "tf": 0.2857142857142857, "df": 2, "idf": 0.0, "tfidf": 0.0, "max_tfidf": 0.0, "mean_tfidf": 0.0, "sum_tfidf": 0.0, "top_docs": [["DocA", 0.0], ["DocB", 0.0]]}
```

---

## 6. Module Interface Checklist by Owner

| Branch | Owner | Consumes | Produces | Key Contract Verification |
| :--- | :--- | :--- | :--- | :--- |
| `feat/infra` | Thượng Hải | `infra/*`, `infra/ubuntu/*` | Running HDFS (`:9000`) + Spark (`:7077`) | `1 Master + 2 Ubuntu Workers` via Tailscale, `dfs.replication=2` |
| `feat/crawler` | Đoàn Việt | `data/urls/urls_*.txt` | Stage 1 `RawWikiPage` JSONL | `status == 200`, redirect-resolved `doc_id`, no `#fragment` |
| `feat/parser` | Vũ Huyền | Stage 1 JSONL | Stage 2 `CleanDocument` JSONL | `total_terms == len(tokens) >= 1`, `[a-z0-9]+`, no pure digits |
| `feat/spark` | Tiệp | Stage 2 JSONL | Stage 3A `TermDocTFIDF` JSONL | Pooled `TF = count / L_total`, `broadcast(N, L_total)`, `ln(N / df)` |
| `feat/merge` | Trang | Stage 3A JSONL | Stage 3B `MergedTermTFIDF` JSONL | `tfidf = tf * idf`, `top_docs` sorted `(-doc_tfidf, doc_id)` |
| `feat/ui-fault` | Quang | Stage 3B JSONL | CLI Search + Web UI (`:8765`) + Failover | Displays `Merged TF-IDF`, `Merged TF`, Top-K Wikipedia links |
| `docs/slides-diagrams` | Nhật Nguyễn | Architecture & Dataflow SVGs | `data/urls/*`, 14 Slides & Script | Visual dataflow & architecture match `1 Master + 2 Workers` |
