#!/usr/bin/env python3
"""Run the whole pipeline on one file from the command line.

Useful for producing the report numbers on the full dataset without clicking
through the UI. It profiles the data, prepares it, runs the analytics jobs, and
writes every result to ``docs/results/`` so the numbers can be pasted into the
report.

    python scripts/run_pipeline.py --dataset data/raw/online_retail_ii.csv --format csv
    python scripts/run_pipeline.py --dataset data/raw/online_retail_ii.csv --jobs profile,prep
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from cloudspark.config import get_settings  # noqa: E402
from cloudspark.runner import resolve_spark_submit  # noqa: E402

DEFAULT_JOBS = "profile,prep,kmeans,supervised,timeagg,fpgrowth"
RESULTS_DIR = PROJECT_ROOT / "docs" / "results"


def run_job(job: str, dataset: Path, fmt: str, params: dict, out_dir: Path) -> dict:
    settings = get_settings()
    result_path = out_dir / f"{job}.json"
    output_dir = out_dir / f"out-{job}"
    command = [
        resolve_spark_submit(settings),
        "--master", settings.spark_master,
        "--name", f"cloudspark-pipeline-{job}",
        "--conf", f"spark.driver.memory={settings.spark_driver_memory}",
        "--conf", f"spark.executor.memory={settings.spark_executor_memory}",
        str(PROJECT_ROOT / "cloudspark" / "jobs" / "run_job.py"),
        "--job", job,
        "--input", dataset.resolve().as_uri(),
        "--input-format", fmt,
        "--output", output_dir.as_uri(),
        "--result", str(result_path),
        "--params", json.dumps(params),
    ]
    started = time.time()
    print(f"[{job}] starting ...", flush=True)
    completed = subprocess.run(command, cwd=str(PROJECT_ROOT))
    elapsed = round(time.time() - started, 1)
    payload = json.loads(result_path.read_text()) if result_path.exists() else {}
    status = payload.get("status", "failed" if completed.returncode else "completed")
    print(f"[{job}] {status} in {elapsed}s", flush=True)
    return payload


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--dataset", required=True)
    parser.add_argument("--format", default="csv", choices=["csv", "json", "parquet"])
    parser.add_argument("--jobs", default=DEFAULT_JOBS)
    parser.add_argument("--out", default=str(RESULTS_DIR))
    parser.add_argument("--params", default="{}", help="extra job parameters as JSON")
    args = parser.parse_args()

    dataset = Path(args.dataset)
    out_dir = Path(args.out)
    out_dir.mkdir(parents=True, exist_ok=True)
    params = json.loads(args.params)
    params.setdefault("size_bytes", dataset.stat().st_size)

    summary = {}
    for job in [item.strip() for item in args.jobs.split(",") if item.strip()]:
        payload = run_job(job, dataset, args.format, params, out_dir)
        summary[job] = {
            "status": payload.get("status"),
            "wall_seconds": payload.get("wall_seconds"),
            "error": payload.get("error"),
            "metrics": payload.get("metrics"),
        }
        (out_dir / f"{job}.json").write_text(json.dumps(payload, indent=2, default=str))

    (out_dir / "summary.json").write_text(json.dumps(summary, indent=2, default=str))
    print(f"results written to {out_dir}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
