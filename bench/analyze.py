#!/usr/bin/env python3
"""Summarise the benchmark runs: mean / median, speedup, efficiency, chart.

Reads ``bench/results/runs.csv`` and writes:

* ``summary.csv``  - one row per job and cluster size
* ``table.md``     - the table that goes into the report
* ``speedup.png``  - runtime and speedup / efficiency chart
"""

from __future__ import annotations

import csv
import os
import statistics
from collections import defaultdict
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
RESULTS_DIR = Path(os.environ.get("BENCH_RESULTS_DIR", PROJECT_ROOT / "bench" / "results"))
RUNS_CSV = RESULTS_DIR / "runs.csv"


def load_rows():
    if not RUNS_CSV.exists():
        raise SystemExit(f"{RUNS_CSV} not found - run bench/run_bench.py first")
    with RUNS_CSV.open(newline="") as handle:
        rows = list(csv.DictReader(handle))
    return [row for row in rows if row["status"] == "completed"]


def summarise(rows):
    grouped = defaultdict(list)
    for row in rows:
        grouped[(row["job"], int(row["config_workers"]))].append(float(row["compute_seconds"] or row["wall_seconds"]))

    summary = []
    for job in sorted({job for job, _ in grouped}):
        baseline = None
        for workers in sorted(workers for current_job, workers in grouped if current_job == job):
            values = grouped[(job, workers)]
            mean = statistics.mean(values)
            median = statistics.median(values)
            if baseline is None:
                baseline, base_workers = mean, workers
            speedup = baseline / mean if mean else 0.0
            summary.append(
                {
                    "job": job,
                    "workers": workers,
                    "runs": len(values),
                    "mean_seconds": round(mean, 3),
                    "std_seconds": round(statistics.stdev(values), 3) if len(values) > 1 else 0.0,
                    "median_seconds": round(median, 3),
                    "min_seconds": round(min(values), 3),
                    "max_seconds": round(max(values), 3),
                    "speedup": round(speedup, 3),
                    "efficiency": round(speedup * base_workers / workers, 3),
                }
            )
    return summary


def write_summary(summary):
    path = RESULTS_DIR / "summary.csv"
    with path.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(summary[0].keys()))
        writer.writeheader()
        writer.writerows(summary)
    return path


def write_table(summary):
    lines = [
        "| Job | Workers | Runs | Mean (s) | Std (s) | Median (s) | Speedup | Efficiency |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for row in summary:
        lines.append(
            f"| {row['job']} | {row['workers']} | {row['runs']} | {row['mean_seconds']} | {row['std_seconds']} | "
            f"{row['median_seconds']} | {row['speedup']} | {row['efficiency']} |"
        )
    path = RESULTS_DIR / "table.md"
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


def plot(summary):
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        print("matplotlib is not installed - skipping the chart")
        return None

    jobs = sorted({row["job"] for row in summary})
    figure, axes = plt.subplots(1, 3, figsize=(13, 4))
    for job in jobs:
        points = [row for row in summary if row["job"] == job]
        workers = [row["workers"] for row in points]
        axes[0].plot(workers, [row["mean_seconds"] for row in points], marker="o", label=job)
        axes[1].plot(workers, [row["speedup"] for row in points], marker="o", label=job)
        axes[2].plot(workers, [row["efficiency"] for row in points], marker="o", label=job)
    workers_all = sorted({row["workers"] for row in summary})
    axes[1].plot(workers_all, [value / workers_all[0] for value in workers_all], linestyle="--", color="grey", label="ideal")
    axes[0].set_xlabel("worker nodes")
    axes[0].set_ylabel("mean runtime (s)")
    axes[0].set_title("Runtime by cluster size")
    axes[1].set_xlabel("worker nodes")
    axes[1].set_ylabel("speedup vs 1 worker")
    axes[1].set_title("Speedup and ideal scaling")
    axes[2].set_xlabel("worker nodes")
    axes[2].set_ylabel("efficiency")
    axes[2].set_title("Efficiency")
    axes[2].set_ylim(0, 1.15)
    for axis in axes:
        axis.set_xticks(workers_all)
        axis.grid(alpha=0.3)
        axis.legend()
    figure.tight_layout()
    path = RESULTS_DIR / "speedup.png"
    figure.savefig(path, dpi=160)
    return path


def main() -> int:
    rows = load_rows()
    if not rows:
        raise SystemExit("no completed runs in runs.csv")
    summary = summarise(rows)
    print(write_summary(summary))
    print(write_table(summary))
    chart = plot(summary)
    if chart:
        print(chart)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
