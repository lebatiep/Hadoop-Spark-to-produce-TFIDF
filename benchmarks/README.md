# Scalability & Fault-Tolerance Benchmarks (`docs/slides-diagrams` — Nhat Nguyen & `feat/ui-fault` — Quang)

- Corpus scaling: `50`, `200`, `500`, `1000` Wikipedia pages (`Serial` vs. `Hadoop MR` vs. `Spark`).
- Worker scale-out: `1`, `2`, `3`, `4` Spark Workers (`Speedup` & `Parallel Efficiency`).
- Fault-tolerance tests: Live Spark Worker container kill & HDFS DataNode stop during execution.
