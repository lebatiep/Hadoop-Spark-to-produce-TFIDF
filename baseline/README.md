# Reference Baselines (`feat/merge` — Trang)

Architectural reference baseline directory comparing traditional 3-Job disk-persisted Hadoop MapReduce (`WordCount` $\rightarrow$ `CorpusSize & TF` $\rightarrow$ `DF/IDF & Merge`, requiring 6 physical HDFS disk I/O stages) against our single-shuffle In-Memory Apache Spark Pooled TF-IDF DAG (`spark_jobs/`).
