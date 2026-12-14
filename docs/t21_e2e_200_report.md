# Task T21 — End-to-End 200-Page Multi-Host Ubuntu Pipeline Execution Report

> **Owner:** Lê Bá Tiệp (`feat/spark` — Spark Core TF-IDF & Tech Lead)  
> **Cluster Topology:** `1 Master Node (Windows/WSL2 100.105.247.90)` + `2 Ubuntu Worker Nodes (worker-trang 100.108.154.119 & worker-hai 100.101.213.97)` via Tailscale Mesh VPN  
> **Deliverables:** `scripts/run_pipeline.sh`, `infra/ubuntu/*`, `data/urls/urls_200.txt`, and verified 200-URL Pooled/Merged TF-IDF execution results.

---

## 1. One-Command Multi-Host Execution

```bash
# Run end-to-end across 1 Master + 2 Ubuntu Workers (Crawl -> NLP -> HDFS Rep=2 -> Spark Stage 3A & 3B)
./scripts/run_pipeline.sh --mode ubuntu --urls data/urls/urls_200.txt --top 20

# Launch live Web Search UI reading directly from multi-host HDFS (:8765)
python3 -m app.web_app --source hdfs://master-node:9000/output/merged_tfidf --port 8765
```

### Distributed Optimizations Verified on Live 3-Host Cluster
- **100% 2-Way HDFS Block Mirroring (`dfs.replication = 2`)**: Every shard in `/data/clean`, `/output/per_doc_tfidf`, and `/output/merged_tfidf` is mirrored across **both** `worker-trang` (`100.108.154.119:9866`) and `worker-hai` (`100.101.213.97:9876`) with `Under-replicated blocks: 0 (0.0%)`.
- **Broadcast Corpus Constants**: Spark Driver ships `sc.broadcast((N, L_total))` once per Worker JVM instead of per task.
- **Co-Partitioned In-Memory Join (`.partitionBy(8).cache()`)**: Configured to `8` RDD hash partitions (`2x` total Spark Worker CPU cores across `worker-trang` + `worker-hai`), joining `TF_merged(t)` and `IDF(t) = ln(N / DF(t))` in Executor RAM with zero secondary network shuffle.

---

## 2. Live Multi-Host Execution Metrics (`data/urls/urls_200.txt`)

Measured directly from the live 3-machine cluster run (`master-node` + `worker-trang` + `worker-hai`):

| Pipeline Metric | Measured Value | Distributed Systems Significance |
| :--- | :---: | :--- |
| **Input Seed URLs (`urls_200.txt`)** | `200` Wikipedia URLs | Sharded across both Ubuntu Workers via Spark Executors |
| **Canonical Deduplicated Articles ($N$)** | `198` unique articles | Post-redirect deduplication (`0` empty documents) |
| **Stage 1–2 Distributed Crawl & Clean Time** | `64.17 s` (`3.09 docs/s`) | Parallel HTTPS fetch + `-95.3%` HTML boilerplate stripping |
| **Pooled Merged Corpus Length ($L_{\text{total}}$)** | `224,967` clean tokens | Virtual super-document denominator for $\text{TF}_{\text{merged}}(t)$ |
| **Stage 3A Unique `(term, doc_id)` Postings** | `101,242` postings (`23.77 s`) | `8` mirrored HDFS partitions (`~23.2 MB`, `Rep=2`) |
| **Stage 3B Global Merged Vocabulary ($|V|$)** | `26,055` unique terms (`16.05 s`) | Bounded Top-10 `aggregateByKey` (`~10.3 MB`, `Rep=2`) |
| **Total End-to-End Multi-Host Runtime** | **`130 s`** | Full Crawl $\rightarrow$ HDFS $\rightarrow$ Spark Stage 3A $\rightarrow$ Stage 3B |
| **Global Simplex & Oracle Consistency** | `< 1e-12` (`PASS`) | $\sum_{t \in V} \text{TF}_{\text{merged}}(t) = 1.0$ & exact IEEE-754 match |

---

## 3. Top-20 Global Merged TF-IDF Terms Across 200 Wikipedia URLs (`Merged_TF × IDF`)

Ranked descending by `tfidf = tf * idf`, where `tf = count / 224967` and `idf = ln(198 / df)`:

| Rank | `term` | Pooled `count` | `df` | `tf` (`Merged TF`) | `idf` | `tfidf` (`Merged TF-IDF`) | Top Contributing Article (`doc_id`) |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :--- |
| 1 | `ai` | `348` | `4` | `0.001547` | `3.901973` | **`0.006036`** | `Artificial_intelligence` (`0.004770`) |
| 2 | `instruments` | `755` | `36` | `0.003356` | `1.704748` | **`0.005721`** | `Musical_instrument` (`0.001485`) |
| 3 | `quantum` | `730` | `38` | `0.003245` | `1.650681` | **`0.005356`** | `Quantum_mechanics` (`0.001328`) |
| 4 | `learning` | `480` | `18` | `0.002134` | `2.397895` | **`0.005116`** | `Machine_learning` (`0.002633`) |
| 5 | `roman` | `585` | `28` | `0.002600` | `1.956063` | **`0.005087`** | `Ancient_Rome` (`0.001635`) |
| 6 | `music` | `637` | `38` | `0.002832` | `1.650681` | **`0.004674`** | `Classical_music` (`0.001211`) |
| 7 | `data` | `682` | `49` | `0.003032` | `1.396447` | **`0.004233`** | `Machine_learning` (`0.000751`) |
| 8 | `german` | `509` | `31` | `0.002263` | `1.854280` | **`0.004195`** | `Axis_powers` (`0.000981`) |
| 9 | `war` | `532` | `36` | `0.002365` | `1.704748` | **`0.004031`** | `Axis_powers` (`0.001197`) |
| 10 | `dna` | `452` | `30` | `0.002009` | `1.887070` | **`0.003791`** | `Agarose_gel_electrophoresis` (`0.000763`) |
| 11 | `germany` | `324` | `15` | `0.001440` | `2.580217` | **`0.003716`** | `Axis_powers` (`0.002110`) |
| 12 | `organ` | `343` | `18` | `0.001525` | `2.397895` | **`0.003656`** | `Organ_landscape_of_East_Frisia` (`0.001471`) |
| 13 | `ddm` | `147` | `1` | `0.000653` | `5.288267` | **`0.003456`** | `Distributed_Data_Management_Architecture` (`0.003456`) |
| 14 | `soviet` | `239` | `9` | `0.001062` | `3.091042` | **`0.003284`** | `World_War_II` (`0.001649`) |
| 15 | `musical` | `383` | `32` | `0.001702` | `1.822531` | **`0.003103`** | `Musical_instrument` (`0.000891`) |
| 16 | `instrument` | `442` | `42` | `0.001965` | `1.550597` | **`0.003047`** | `Musical_instrument` (`0.000469`) |
| 17 | `sound` | `403` | `37` | `0.001791` | `1.677349` | **`0.003005`** | `Optical_sound` (`0.000440`) |
| 18 | `kampinos` | `119` | `1` | `0.000529` | `5.288267` | **`0.002797`** | `Battle_of_Jaktorów` (`0.002797`) |
| 19 | `rome` | `294` | `24` | `0.001307` | `2.110213` | **`0.002758`** | `Ancient_Rome` (`0.001294`) |
| 20 | `japan` | `185` | `7` | `0.000822` | `3.342357` | **`0.002749`** | `Axis_powers` (`0.001322`) |
