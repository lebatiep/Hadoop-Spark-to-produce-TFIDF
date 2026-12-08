# Scalability & Fault-Tolerance Benchmarks (`docs/slides-diagrams` — Nhat Nguyen & `feat/ui-fault` — Quang)

- Corpus scaling: `50`, `200`, `500`, `1000` Wikipedia pages (`Serial` vs. `Hadoop MR` vs. `Spark`).
- Worker scale-out: `1`, `2`, `3`, `4` Spark Workers (`Speedup` & `Parallel Efficiency`).
- Fault-tolerance tests: Live Spark Worker container kill & HDFS DataNode stop during execution.

## T29 — Spark worker failure

`fault_spark.sh` starts the supplied job, waits until the Spark REST API reports an
executor on `spark-worker-2` with active tasks, stops that worker immediately, and
waits for the job to finish. It restores the worker on exit and preserves the job
log, worker log, executor snapshot, stop time, and restart log in a new directory.
Run it with Bash, Docker CLI, and Python 3 on the host running the cluster.

1. Run the real TF-IDF job on the agreed 500-document input with all workers up.
   Save its per-document TF-IDF output to a healthy-run directory.
2. Run the same job and input through the script with a fresh output path and
   evidence directory. The following example uses the T21 job with the T17
   500-page corpus already cleaned and uploaded to HDFS.

   ```bash
   bash benchmarks/fault_spark.sh /tmp/t29-evidence -- \
     docker exec -e PYTHONPATH=/workspace spark-master \
     /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
     --conf spark.executorEnv.PYTHONPATH=/workspace --conf spark.cores.max=3 \
     /workspace/spark_jobs/tfidf_pipeline.py \
     --input hdfs://namenode:9000/data/t29_20261208/urls_500_clean.jsonl \
     --output hdfs://namenode:9000/output/t29_20261208/fault \
     --partitions 48 --top 0 --keep-ui-sec 70
   ```

   Use the same inputs and Spark options for the healthy run with a separate
   output path. The recorded run used Spark 3.5.1 and Python 3.10 on the
   driver and workers. Point both `PYSPARK_PYTHON` and `PYSPARK_DRIVER_PYTHON`
   at the installed Python 3.10 interpreter if the image defaults to Python 3.8.
   `SPARK_UI_URL` defaults to `http://localhost:4040`. Set it to the running driver
   UI if its port differs. `SPARK_ACTIVE_TIMEOUT` defaults to 120 seconds.
   Set `PYTHON=python` where Python is installed under that command.
3. Capture screenshots from Spark UI 8080/4040 showing the lost executor and tasks
   running again on surviving workers. A successful job exit alone does not prove
   task recomputation or correct output.
4. Export both healthy and fault-run per-document outputs as local JSONL files or
   Spark part directories, then use the T25 verifier to compare every `(term, doc_id)` and score with
   `python tests/verify_consistency.py FAULT_OUTPUT HEALTHY_OUTPUT --expected-documents 500`.
   Preserve the comparison log alongside the screenshots in the evidence folder.

T29 acceptance requires the real 500-page run, the task-rescheduling screenshots,
and a successful output comparison. A mock test of this script only verifies its
orchestration. If interrupted, inspect the Spark UI for a surviving application
and cancel it before retrying. The script preserves existing result directories
and leaves job output path selection to the supplied command.

The recorded run completed in 33.33 seconds with all workers and 35.39 seconds
with one worker stopped. Spark retried partition 0 successfully on another
executor. All 250,479 TF-IDF scores across 500 articles matched exactly.
See the [Spark UI screenshot](evidence/t29/spark-stage-task-attempts.png) and
the [comparison log](evidence/t29/consistency.txt).
