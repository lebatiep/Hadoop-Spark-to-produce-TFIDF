#!/usr/bin/env python3
"""Corpus Scalability Benchmark (50, 200, 500, 1000 Wikipedia pages)."""

from __future__ import annotations

import argparse
import csv
import json
import statistics
import subprocess
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Optional

ROOT = Path(__file__).resolve().parent.parent


def sh(cmd: list[str]) -> tuple[int, float, str]:
    t0 = time.perf_counter()
    p = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, check=False)
    return p.returncode, time.perf_counter() - t0, (p.stdout or "") + "\n" + (p.stderr or "")


def prepare_dataset(size: int, skip_crawl: bool, workers: int = 8) -> tuple[int, int, str]:
    urls_path = ROOT / f"data/urls/urls_{size}.txt"
    raw_rel = f"data/raw/urls_{size}_raw.jsonl"
    clean_rel = f"data/clean/urls_{size}_clean.jsonl"
    clean_path = ROOT / clean_rel
    clean_path.parent.mkdir(parents=True, exist_ok=True)
    (ROOT / raw_rel).parent.mkdir(parents=True, exist_ok=True)

    crawl_str = "CACHED"
    if not (skip_crawl and clean_path.exists() and clean_path.stat().st_size > 0):
        urls = list(dict.fromkeys(
            u.strip() for u in urls_path.read_text(encoding="utf-8").splitlines()
            if u.strip() and not u.strip().startswith("#")
        ))
        n_workers = max(1, min(workers, len(urls)))
        print(f"  [1/3] Crawling & cleaning {len(urls)} pages ({n_workers} shards)...")
        t0 = time.perf_counter()

        with tempfile.TemporaryDirectory(prefix=f"b{size}_", dir=ROOT / "data/raw") as tmp:
            tmp_dir = Path(tmp)
            shards = []
            for i in range(n_workers):
                in_f = tmp_dir / f"in_{i}.txt"
                out_f = tmp_dir / f"out_{i}.jsonl"
                in_f.write_text("\n".join(urls[i::n_workers]) + "\n", encoding="utf-8")
                shards.append((in_f, out_f))

            def fetch(pair: tuple[Path, Path]) -> None:
                in_r = pair[0].relative_to(ROOT).as_posix()
                out_r = pair[1].relative_to(ROOT).as_posix()
                sh([
                    "docker", "exec", "-e", "PYTHONPATH=/workspace", "spark-master",
                    "python3", "-m", "crawler.wiki_fetcher",
                    "--input", f"/workspace/{in_r}", "--output", f"/workspace/{out_r}",
                ])

            with ThreadPoolExecutor(max_workers=n_workers) as pool:
                list(pool.map(fetch, shards))

            with (ROOT / raw_rel).open("w", encoding="utf-8") as fout:
                for _, out_f in shards:
                    if out_f.exists():
                        fout.write(out_f.read_text(encoding="utf-8"))

            rc, _, out = sh([
                "docker", "exec", "-e", "PYTHONPATH=/workspace", "spark-master",
                "python3", "-m", "preprocessor.tokenizer",
                "--input", f"/workspace/{raw_rel}", "--output", f"/workspace/{clean_rel}",
            ])
            if rc != 0:
                raise RuntimeError(f"Tokenizer error:\n{out[-500:]}")
        crawl_str = f"{time.perf_counter() - t0:.2f}"

    docs = [json.loads(line) for line in clean_path.read_text(encoding="utf-8").splitlines() if line.strip()]
    n_docs = len(docs)
    n_tokens = sum(d.get("total_terms", len(d.get("tokens", []))) for d in docs)

    sh(["docker", "exec", "namenode", "hdfs", "dfs", "-mkdir", "-p", "/data/bench", "/output/bench"])
    rc, _, out = sh(["bash", "scripts/hdfs_manage.sh", "put", clean_rel, f"/data/bench/urls_{size}_clean.jsonl"])
    if rc != 0:
        raise RuntimeError(f"HDFS upload error:\n{out[-500:]}")

    print(f"  [Ready] N={n_docs} docs | Tokens={n_tokens:,} | Crawl={crawl_str}s")
    return n_docs, n_tokens, crawl_str


def bench_serial(size: int, runs: int) -> Optional[float]:
    if not (ROOT / "baseline/serial_tfidf.py").exists():
        print("  [Serial] PENDING (waiting for Trang - T11)")
        return None
    (ROOT / "output/bench").mkdir(parents=True, exist_ok=True)
    times = []
    for r in range(1, runs + 1):
        rc, dt, out = sh([
            "docker", "exec", "-e", "PYTHONPATH=/workspace", "spark-master",
            "python3", "/workspace/baseline/serial_tfidf.py",
            "--input", f"/workspace/data/clean/urls_{size}_clean.jsonl",
            "--output", f"/workspace/output/bench/serial_{size}_r{r}.jsonl",
        ])
        if rc != 0:
            print(f"  [Serial] ERROR run {r}: {out.strip().splitlines()[-1]}")
            return None
        times.append(dt)
        print(f"    Serial run {r}/{runs}: {dt:.2f}s")
    return statistics.mean(times)


def bench_hadoop_mr(size: int, runs: int) -> Optional[float]:
    mr_dir = ROOT / "baseline/hadoop_mr"
    entry = next((p for p in sorted(mr_dir.glob("*")) if p.suffix in {".sh", ".py"} and p.name != "__init__.py"), None)
    if entry is None:
        print("  [Hadoop MR] PENDING (waiting for Trang - T22)")
        return None
    runner = "bash" if entry.suffix == ".sh" else "python3"
    rel_entry = entry.relative_to(ROOT).as_posix()
    times = []
    for r in range(1, runs + 1):
        hdfs_out = f"/output/bench/mr_{size}_r{r}"
        sh(["docker", "exec", "namenode", "hdfs", "dfs", "-rm", "-r", "-f", hdfs_out])
        rc, dt, out = sh([
            "docker", "exec", "-e", "PYTHONPATH=/workspace", "namenode",
            runner, f"/workspace/{rel_entry}",
            "--input", f"/data/bench/urls_{size}_clean.jsonl", "--output", hdfs_out,
        ])
        if rc != 0:
            print(f"  [Hadoop MR] ERROR run {r}: {out.strip().splitlines()[-1]}")
            return None
        times.append(dt)
        print(f"    Hadoop MR run {r}/{runs}: {dt:.2f}s")
    return statistics.mean(times)


def bench_spark(size: int, runs: int, cores: int = 3, partitions: int = 12) -> Optional[float]:
    times = []
    hdfs_in = f"hdfs://namenode:9000/data/bench/urls_{size}_clean.jsonl"
    for r in range(1, runs + 1):
        per_doc = f"hdfs://namenode:9000/output/bench/spark_per_{size}_r{r}"
        merged = f"hdfs://namenode:9000/output/bench/spark_merged_{size}_r{r}"
        t0 = time.perf_counter()
        for script, inp, outp in [
            ("tfidf_pipeline.py", hdfs_in, per_doc),
            ("merge_tfidf.py", per_doc, merged),
        ]:
            rc, _, out = sh([
                "docker", "exec", "-e", "PYTHONPATH=/workspace", "spark-master",
                "/opt/spark/bin/spark-submit", "--master", "spark://spark-master:7077",
                "--conf", "spark.executorEnv.PYTHONPATH=/workspace",
                "--conf", f"spark.cores.max={cores}",
                f"/workspace/spark_jobs/{script}",
                "--input", inp, "--output", outp,
                "--partitions", str(partitions), "--top", "0", "--overwrite",
            ])
            if rc != 0:
                print(f"  [Spark] ERROR {script} run {r}:\n{out[-400:]}")
                return None
        dt = time.perf_counter() - t0
        times.append(dt)
        print(f"    Spark (3 Workers) run {r}/{runs}: {dt:.2f}s")
    return statistics.mean(times)


def main() -> None:
    ap = argparse.ArgumentParser(description="Task T32: Corpus Scalability Benchmark")
    ap.add_argument("--datasets", type=int, nargs="+", default=[50, 200, 500, 1000])
    ap.add_argument("--runs", type=int, default=3)
    ap.add_argument("--skip-crawl", action="store_true")
    args = ap.parse_args()

    headers = [
        "Dataset",
        "Wiki Pages (N)",
        "Clean Tokens",
        "Crawl & Clean Time (s)",
        "Serial Baseline (s)",
        "Hadoop MapReduce (s)",
        "Apache Spark (s)",
        "Speedup (Spark vs. Serial)",
        "Speedup (Spark vs. Hadoop MR)",
    ]
    rows = []

    for size in args.datasets:
        print(f"\n=== Benchmarking urls_{size}.txt ({args.runs} runs) ===")
        n_docs, n_tokens, crawl_s = prepare_dataset(size, args.skip_crawl)
        t_serial = bench_serial(size, args.runs)
        t_mr = bench_hadoop_mr(size, args.runs)
        t_spark = bench_spark(size, args.runs)

        rows.append([
            f"urls_{size}.txt",
            str(n_docs),
            str(n_tokens),
            crawl_s,
            f"{t_serial:.2f}" if t_serial else "PENDING",
            f"{t_mr:.2f}" if t_mr else "PENDING",
            f"{t_spark:.2f}" if t_spark else "ERROR",
            f"{t_serial / t_spark:.2f}x" if (t_serial and t_spark) else "PENDING",
            f"{t_mr / t_spark:.2f}x" if (t_mr and t_spark) else "PENDING",
        ])

    res_dir = ROOT / "benchmarks/results"
    res_dir.mkdir(parents=True, exist_ok=True)
    with (res_dir / "t32_table1.csv").open("w", newline="", encoding="utf-8") as f:
        csv.writer(f).writerows([headers, *rows])

    md = ["| " + " | ".join(headers) + " |", "| " + " | ".join(["---"] * len(headers)) + " |"]
    md += ["| " + " | ".join(r) + " |" for r in rows]
    (res_dir / "t32_table1.md").write_text("\n".join(md) + "\n", encoding="utf-8")
    print("\n" + "\n".join(md))


if __name__ == "__main__":
    main()
