#!/usr/bin/env python3
"""Performance study: K-Means and the cancellation classifier at several cluster sizes.

Only the number of cores changes between settings:

* the raw dataset is first converted once to Parquet in 16 files, because a multi-line
  CSV cannot be split and would be read by one task whatever the cluster size;
* shuffle partitions are fixed at 16 and adaptive execution is off;
* each worker has one core and ``spark.cores.max`` = N, so a setting uses N workers;
* each setting has one untimed warm-up, then three recorded runs. Every run is a new
  Spark application.

``compute_seconds`` covers the whole task inside Spark (session start, read, features, fit,
evaluation, write); ``fit_seconds`` is the model stage alone. ``wall_seconds`` adds
spark-submit and JVM start.

    python bench/run_bench.py --mode cluster --configs 1,2,4 \\
        --dataset s3a://cloudspark/cloudspark/datasets/ds-xxxx/raw.csv
    python bench/run_bench.py --mode local --configs 1,2 --dataset data/raw/online_retail_ii.csv
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import socket
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from cloudspark.config import get_settings  # noqa: E402
from cloudspark.runner import resolve_spark_submit  # noqa: E402
from cloudspark.storage import build_storage  # noqa: E402

RESULTS_DIR = Path(os.environ.get("BENCH_RESULTS_DIR", PROJECT_ROOT / "bench" / "results"))
RUNS_CSV = RESULTS_DIR / "runs.csv"
PARTITIONS = 16
FIT_STAGE = {"kmeans": "cluster", "supervised": "fit"}
FIELDS = [
    "timestamp", "job", "config_workers", "mode", "master", "run", "wall_seconds",
    "compute_seconds", "fit_seconds", "status", "app_id", "spark_version", "host", "cpu_count",
    "partitions", "scale", "error",
]


def submit(args, script: Path, script_args: list[str], cores: int, name: str) -> int:
    settings = get_settings()
    master = f"local[{cores}]" if args.mode == "local" else (args.master or settings.spark_master)
    # The job builds its session from these variables, so they, not --conf, decide.
    env = dict(
        os.environ,
        PYTHONPATH=str(PROJECT_ROOT),
        PYSPARK_PYTHON=sys.executable,
        SPARK_SQL_SHUFFLE_PARTITIONS=str(PARTITIONS),
        SPARK_EXTRA_CONF=(
            f"spark.sql.adaptive.enabled=false,spark.cores.max={cores},spark.executor.cores=1"
        ),
    )
    command = [
        resolve_spark_submit(settings), "--master", master, "--name", name,
        "--conf", f"spark.driver.memory={args.driver_memory}",
        "--conf", f"spark.executor.memory={args.executor_memory}",
        "--conf", f"spark.cores.max={cores}",
        "--conf", "spark.executor.cores=1",
        str(script), *script_args,
    ]
    with open(RESULTS_DIR / f"log-{name}.txt", "wb") as log:
        return subprocess.run(
            command, stdout=log, stderr=subprocess.STDOUT, cwd=str(PROJECT_ROOT), env=env
        ).returncode


def run_once(args, source: str, output: str, job: str, cores: int, run_index: int) -> dict:
    name = f"bench-{job}-w{cores}-r{run_index}"
    result_path = RESULTS_DIR / f"result-{name}.json"
    result_path.unlink(missing_ok=True)
    params = {"k": 4} if job == "kmeans" else {}
    started = time.time()
    code = submit(
        args, PROJECT_ROOT / "cloudspark" / "jobs" / "run_job.py",
        ["--job", job, "--input", source, "--input-format", "parquet",
         "--output", f"{output}/{name}", "--result", str(result_path), "--params", json.dumps(params)],
        cores, name,
    )
    wall = round(time.time() - started, 3)
    payload = json.loads(result_path.read_text()) if result_path.exists() else {}
    status = payload.get("status", "failed") if code == 0 else "failed"
    import pyspark

    return {
        "timestamp": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "job": job,
        "config_workers": cores,
        "mode": args.mode,
        "master": payload.get("spark_master", ""),
        "run": run_index,
        "wall_seconds": wall,
        "compute_seconds": payload.get("wall_seconds", ""),
        "fit_seconds": (payload.get("timings") or {}).get(FIT_STAGE.get(job, ""), ""),
        "status": status,
        "app_id": payload.get("app_id", ""),
        "spark_version": pyspark.__version__,
        "host": socket.gethostname(),
        "cpu_count": os.cpu_count(),
        "partitions": PARTITIONS,
        "scale": args.scale,
        "error": (payload.get("error") or "")[:300],
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--dataset", required=True, help="raw dataset: a path or an s3a:// URI")
    parser.add_argument("--format", default="csv", choices=["csv", "json", "parquet"])
    parser.add_argument("--jobs", default="kmeans,supervised")
    parser.add_argument("--configs", default="1,2,4", help="numbers of one-core workers")
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--scale", type=int, default=1, help="repeat every row this many times")
    parser.add_argument("--mode", default="local", choices=["local", "cluster"])
    parser.add_argument("--master", default=None, help="cluster master, default SPARK_MASTER")
    parser.add_argument("--driver-memory", default="1g")
    parser.add_argument("--executor-memory", default="1g")
    args = parser.parse_args()

    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    configs = [int(item) for item in args.configs.split(",") if item.strip()]
    storage = build_storage(get_settings())
    dataset = args.dataset if "://" in args.dataset else Path(args.dataset).resolve().as_uri()
    source = storage.spark_uri("bench/input")
    output = storage.spark_uri("bench/out")

    print("converting the dataset to Parquet in 16 files ...", flush=True)
    if submit(args, PROJECT_ROOT / "bench" / "make_input.py",
              [dataset, args.format, source, str(PARTITIONS), str(args.scale)], max(configs), "make-input"):
        print((RESULTS_DIR / "log-make-input.txt").read_text(errors="replace")[-3000:])
        return 1

    # Each study starts a new file, so runs of different setups are never mixed.
    if RUNS_CSV.exists():
        RUNS_CSV.rename(RUNS_CSV.with_name(f"runs-before-{int(time.time())}.csv"))
    failures = 0
    with RUNS_CSV.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=FIELDS)
        writer.writeheader()
        for job in [item.strip() for item in args.jobs.split(",") if item.strip()]:
            for cores in configs:
                for run_index in range(args.runs + 1):
                    row = run_once(args, source, output, job, cores, run_index)
                    label = "warm-up" if run_index == 0 else f"run {run_index}"
                    print(f"{job} workers={cores} {label}: {row['status']} "
                          f"{row['compute_seconds']}s {row['error']}", flush=True)
                    if run_index:
                        writer.writerow(row)
                        handle.flush()
                        failures += row["status"] != "completed"
    print(f"runs written to {RUNS_CSV}")
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
