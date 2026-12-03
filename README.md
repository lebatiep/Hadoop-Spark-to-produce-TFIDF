# Hadoop & Apache Spark — Distributed Wikipedia Merged TF-IDF

> **Course:** Distributed Systems — ICT Department, USTH (Lecturer: Dr. Tran Giang Son)  
> **Topic 2:** Given a list of Wikipedia page URLs, crawl them and compute the merged TF-IDF of all pages using an advanced MapReduce framework (Hadoop HDFS + Apache Spark).  
> **Reference:** [deepakguptancsu/TFIDF-implementation-parallel-computing](https://github.com/deepakguptancsu/TFIDF-implementation-parallel-computing)

---

## 1. System Overview & Core Pillars

This project implements an end-to-end distributed text analytics pipeline on **Linux Docker Containers**:
1. **Distributed Ingestion & Preprocessing**: Canonicalizes & deduplicates input Wikipedia URLs, fetches HTML concurrently with Wikimedia-compliant `User-Agent` and exponential backoff retries, extracts clean article text (`#mw-content-text`), and tokenizes/filters stopwords.
2. **Distributed Storage (Hadoop HDFS)**: Persists cleaned JSONL documents across replicated HDFS blocks (`Replication = 2`), co-located with Spark Workers to maximize **Data Locality**.
3. **Advanced MapReduce Compute (Apache Spark Core)**: Computes per-document `TF(t, d)`, broadcasts total document count `N`, synchronizes global `DF(t)` and `IDF(t)` across a Shuffle Barrier, and aggregates **Global Merged TF-IDF** in memory (`.cache()`) — eliminating the multi-stage disk I/O bottleneck of traditional 3-job Hadoop MapReduce.
4. **Verification & Fault-Tolerance**: Automatically verifies numerical consistency (`|Spark - Serial| < 1e-6`) and survives live Spark Worker / HDFS DataNode container crashes.

---

## 2. Repository Structure & Team Ownership ("Who Does What")

| Member | Role | Git Branch | Owned Directories |
| :--- | :--- | :--- | :--- |
| **Tiep** *(Team Lead - Core 1)* | Spark Core TF-IDF & Tech Lead | `feat/spark` | `spark_jobs/tf_stage.py`, `spark_jobs/tfidf_pipeline.py`, `docs/` |
| **Trang** *(Core 2)* | Merged TF-IDF & Hadoop MR Baseline Lead | `feat/merge` | `spark_jobs/merge_tfidf.py`, `baseline/serial_tfidf.py`, `baseline/hadoop_mr/` |
| **Thuong Hai** | Cluster & HDFS Infrastructure Lead | `feat/infra` | `infra/`, `scripts/` |
| **Doan Viet** | Distributed Crawler Engineer | `feat/crawler` | `crawler/`, `pipeline/` |
| **Vu Huyen** | HTML Parser & NLP Preprocessor | `feat/parser` | `preprocessor/`, `data/mock/`, `tests/test_preprocessor.py` |
| **Quang** | Search CLI/UI & Fault-Tolerance Tester | `feat/ui-fault` | `app/`, `tests/verify_consistency.py`, `benchmarks/fault_*.sh` |
| **Nhat Nguyen** | Dataset, Benchmark & Slide Coordinator | `docs/slides-diagrams` | `data/urls/`, `benchmarks/run_benchmarks.py`, `diagrams/`, `slides/` |

---

## 3. Unified Mathematical Specification

To guarantee exact numerical consistency (`< 1e-6`) across **Spark**, **Hadoop MapReduce**, and **Serial Baseline**:

- **Total Documents ($N$)**: Number of unique, non-empty `doc_id` records in the corpus.
- **Term Frequency**:
  $$\text{TF}(t, d) = \frac{\text{count}(t \in d)}{\text{total\_clean\_terms}(d)}$$
- **Document Frequency ($\text{DF}(t)$)**: Number of distinct documents containing term $t$ at least once.
- **Inverse Document Frequency** (natural logarithm $\ln$, i.e. `math.log`):
  $$\text{IDF}(t) = \ln\left(\frac{N}{\text{DF}(t)}\right)$$
- **Per-Document & Merged TF-IDF**:
  $$\text{TF-IDF}(t, d) = \text{TF}(t, d) \times \text{IDF}(t)$$

---

## 4. Git Workflow Rules for All 7 Members

1. **Never push directly to `main`** without review, and **never let one person commit code on behalf of another**. Every member must commit from their own GitHub account.
2. **Checkout your assigned branch**:
   ```bash
   git clone https://github.com/lebatiep/Hadoop-Spark-to-produce-TFIDF.git
   cd Hadoop-Spark-to-produce-TFIDF
   git checkout <your-branch-name>
   ```
3. **Write clear, informative commit messages** (e.g., `feat(spark): implement map-side combiner for term frequency`, `feat(crawler): add exponential backoff on HTTP 429`).
4. **Architecture & StarUML Diagrams**: Open `diagrams/Hadoop_Spark_TFIDF_StarUML.mdj` in StarUML or `diagrams/Slide_Diagrams_Studio.html` in any browser to export HD PNG/SVG visuals for the group presentation.
