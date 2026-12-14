# Fault-Tolerance Verification (`feat/ui-fault` — Quang)

Verifies live resilience of the distributed Wikipedia Pooled / Merged-Document TF-IDF cluster under worker and storage failures:
- **Live Spark Worker & HDFS DataNode Failure:** Kill one physical Ubuntu Worker (`worker-hai`) or Docker container mid-stage and verify zero data loss via **HDFS 2-way block replication (`dfs.replication = 2`)** + **Spark RDD lineage recomputation**.
- **Mathematical Equivalence Check:** Compare the fault-run output against a healthy-run output using `tests/verify_consistency.py` (`< 1e-6` tolerance).

---

## 1. Multi-Host Ubuntu Cluster Fault-Tolerance Test (`1 Master + 2 Workers`)

Because `dfs.replication = 2` mirrors 100% of HDFS blocks across **`worker-trang` (`100.108.154.119`)** and **`worker-hai` (`100.101.213.97`)**, stopping one Worker mid-execution automatically triggers:
1. **HDFS Replica Failover:** NameNode (`master-node:9000`) routes block reads to the surviving replica on `worker-trang` (`:9866`).
2. **Spark RDD Lineage Recovery:** Spark Driver (`master-node:4040`) detects executor heartbeat timeout on `worker-hai` and reschedules lost partitions onto `worker-trang` (`2 Cores, 1.5 GB RAM`).

```bash
# On Master WSL2 during an active 200-URL Spark run:
ssh nephis3@100.101.213.97 "/opt/spark/sbin/stop-worker.sh && /opt/hadoop/bin/hdfs --daemon stop datanode"

# After job finishes cleanly on worker-trang, verify consistency & bring worker-hai back:
./infra/ubuntu/cluster_ctl.sh start
./infra/ubuntu/cluster_ctl.sh status
```

---

## 2. Automated Fault-Injection Script (`T29 — fault_spark.sh`)

`benchmarks/fault_spark.sh` starts a supplied Spark job, polls the Spark REST API until an executor has active tasks, stops a worker mid-flight, waits for Spark lineage recovery to finish, and restores the worker on exit while archiving logs in an evidence directory.

1. Run the TF-IDF job with all workers healthy and save the baseline output.
2. Run the same job and input through `fault_spark.sh` with a fresh output path and evidence directory:

   ```bash
   bash benchmarks/fault_spark.sh /tmp/t29-evidence -- \
     docker exec -e PYTHONPATH=/workspace spark-master \
     /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
     --conf spark.executorEnv.PYTHONPATH=/workspace --conf spark.cores.max=3 \
     /workspace/spark_jobs/tfidf_pipeline.py \
     --input hdfs://namenode:9000/data/clean \
     --output hdfs://namenode:9000/output/t29_fault \
     --partitions 8 --top 0 --keep-ui-sec 70
   ```

3. Capture screenshots from Spark UI (`:8080` / `:4040`) showing the lost executor and tasks recomputed on the surviving worker.
4. Compare the healthy output and fault-recovered output using `tests/verify_consistency.py`:

   ```bash
   python tests/verify_consistency.py FAULT_OUTPUT HEALTHY_OUTPUT
   ```

The recorded T29 verification completed in `33.33s` with all workers healthy and `35.39s` with one worker killed mid-stage (`+2.06s` recovery overhead), retrying partition `0` cleanly on a surviving executor with **100% score match**. See the [Spark UI screenshot](evidence/t29/spark-stage-task-attempts.png) and [comparison log](evidence/t29/consistency.txt).
