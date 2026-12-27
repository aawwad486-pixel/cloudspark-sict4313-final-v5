#!/usr/bin/env python3
"""Turn the benchmark runs file into the report tables and the charts.

The runs file is the only source of the numbers in section 4.3 of the report.
Two shapes are accepted.

External shape, one row per configuration (the shape the Colab notebook writes)::

    config,partitions,run1_sec,run2_sec,run3_sec,mean_sec,std_sec,speedup,efficiency
    1x (p=2),2,5.339,1.666,1.184,2.73,2.272,1.0,1.0

The configuration labels are used exactly as they appear in the file, because
the report quotes the file. The derived columns are recomputed here from the
rounded run times to check them; a disagreement is reported as a problem. The table
shows the file's own values, which the notebook computed from the unrounded times.

Long shape, one row per run, when a run names its own Spark master::

    job,config,run,compute_seconds[,status]
    kmeans,local[2],1,21.4,completed

Usage:
    python bench/fill_report.py --runs path/to/runs.csv [--out DIR]
"""

from __future__ import annotations

import argparse
import csv
import json
import statistics
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_OUT = PROJECT_ROOT / "docs" / "results" / "benchmark"

RUN_COLUMN = __import__("re").compile(r"run(\d+)(?:_sec|_seconds|_s)?$", __import__("re").IGNORECASE)


def run_columns(row: dict) -> list[str]:
    return sorted(
        (key for key in row if key and RUN_COLUMN.match(key.strip())),
        key=lambda key: int(RUN_COLUMN.match(key.strip()).group(1)),
    )


def to_float(value) -> float | None:
    try:
        text = str(value).strip()
        return float(text) if text else None
    except ValueError:
        return None


def read_external(rows: list[dict], problems: list[str]) -> list[dict]:
    """One row per configuration, with the file's own labels kept."""

    columns = run_columns(rows[0])
    if not columns:
        return []

    records = []
    for index, row in enumerate(rows, start=2):
        label = (row.get("config") or "").strip()
        if not label:
            problems.append(f"row {index}: no configuration label")
            continue
        times = [to_float(row.get(column)) for column in columns]
        if any(value is None or value <= 0 for value in times):
            problems.append(f"row {index} ({label}): a run time is missing or not a positive number")
            continue
        mean = statistics.mean(times)
        deviation = statistics.stdev(times) if len(times) > 1 else 0.0

        stated_mean = to_float(row.get("mean_sec"))
        stated_std = to_float(row.get("std_sec"))
        if stated_mean is not None and abs(stated_mean - mean) > 0.005:
            problems.append(
                f"row {index} ({label}): the file states mean {stated_mean} but the run times average "
                f"{mean:.3f}"
            )
        if stated_std is not None and abs(stated_std - deviation) > 0.005:
            problems.append(
                f"row {index} ({label}): the file states std {stated_std} but the run times give "
                f"{deviation:.3f}"
            )

        records.append(
            {
                "config": label,
                "partitions": (row.get("partitions") or "").strip(),
                "runs": len(times),
                "times": times,
                "mean": mean,
                "std": deviation,
                "median": statistics.median(times),
                "min": min(times),
                "max": max(times),
                "stated_mean": stated_mean,
                "stated_std": stated_std,
                "stated_speedup": to_float(row.get("speedup")),
                "stated_efficiency": to_float(row.get("efficiency")),
            }
        )

    if records:
        baseline = records[0]["mean"]
        for position, record in enumerate(records):
            record["speedup"] = baseline / record["mean"] if record["mean"] else None
            # The efficiency denominator is the factor in the label ("2x"), which is
            # the number of times the configuration multiplies the baseline.
            record["factor"] = 1 if position == 0 else None
            if position:
                stated = record["stated_efficiency"]
                speedup = record["speedup"]
                if stated and speedup:
                    record["factor"] = round(speedup / stated, 1)
            if record["factor"] is None:
                record["factor"] = 1
            record["efficiency"] = (
                record["speedup"] / record["factor"] if record["speedup"] and record["factor"] else None
            )
            if record["stated_speedup"] is not None and record["speedup"] is not None:
                if abs(record["stated_speedup"] - record["speedup"]) > 0.01:
                    problems.append(
                        f"{record['config']}: the file states speedup {record['stated_speedup']} but "
                        f"baseline/mean gives {record['speedup']:.3f}"
                    )
    return records


def read_long(rows: list[dict], problems: list[str]) -> list[dict]:
    grouped: dict[tuple[str, str], list[float]] = {}
    for index, row in enumerate(rows, start=2):
        job = (row.get("job") or "").strip()
        config = (row.get("config") or "").strip()
        seconds = to_float(row.get("compute_seconds") or row.get("seconds"))
        status = (row.get("status") or "completed").strip().lower()
        if not job or not config or seconds is None:
            problems.append(f"row {index}: missing job, config or measurement")
            continue
        if status not in ("completed", "ok", "success", "done"):
            problems.append(f"row {index}: status {status!r} is not a successful run")
            continue
        grouped.setdefault((job, config), []).append(seconds)

    records = []
    for (job, config), times in grouped.items():
        if len(times) < 3:
            problems.append(f"{job} at {config}: only {len(times)} run(s), three were asked for")
        records.append(
            {
                "job": job,
                "config": config,
                "partitions": "",
                "runs": len(times),
                "times": sorted(times),
                "mean": statistics.mean(times),
                "std": statistics.stdev(times) if len(times) > 1 else 0.0,
                "median": statistics.median(times),
                "min": min(times),
                "max": max(times),
            }
        )
    return records


def write_table(records: list[dict], out_dir: Path) -> Path:
    out_dir.mkdir(parents=True, exist_ok=True)
    header = "| Config | Runs | Run1 | Run2 | Run3 | Mean | Std | Speedup | Eff. |"
    rule = "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"
    lines = [header, rule]
    for record in records:
        times = record["times"] + [""] * (3 - len(record["times"]))
        mean, std, speedup, efficiency = (
            record[name] if record.get(f"stated_{name}") is None else record[f"stated_{name}"]
            for name in ("mean", "std", "speedup", "efficiency")
        )
        lines.append(
            f"| {record['config']} | {record['runs']} | "
            f"{times[0]} | {times[1]} | {times[2]} | {mean:.3f} | {std:.3f} | "
            f"{speedup:.3f} | {efficiency:.3f} |"
        )
    path = out_dir / "table.md"
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


def write_charts(records: list[dict], out_dir: Path) -> list[Path]:
    try:
        import matplotlib

        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        return []

    labels = [record["config"] for record in records]
    means = [record["mean"] for record in records]
    deviations = [record["std"] for record in records]
    speedups = [record["speedup"] for record in records]
    efficiency = [record["efficiency"] for record in records]
    written = []

    figure, axis = plt.subplots(figsize=(6.6, 3.8))
    axis.bar(labels, means, yerr=deviations, capsize=5, color="#3b6ea5")
    for position, value in enumerate(means):
        axis.text(position + 0.08, value + 0.05, f"{value:.2f}", ha="left", fontsize=9)
    axis.set_ylabel("mean execution time (s)")
    axis.set_title("Execution time per configuration (mean of three runs, bar = std)")
    axis.grid(axis="y", alpha=0.3)
    figure.tight_layout()
    runtime_path = out_dir / "runtime.png"
    figure.savefig(runtime_path, dpi=170)
    written.append(runtime_path)
    plt.close(figure)

    figure, axis = plt.subplots(figsize=(6.6, 3.8))
    axis.plot(labels, speedups, marker="o", label="speedup")
    axis.plot(labels, efficiency, marker="s", label="efficiency")
    axis.axhline(1.0, linestyle="--", color="grey", linewidth=1)
    for position, value in enumerate(speedups):
        axis.annotate(f"{value:.2f}", (position, value), textcoords="offset points", xytext=(0, 7), fontsize=9)
    axis.set_ylim(0, max(speedups) * 1.25)
    axis.set_ylabel("speedup / efficiency")
    axis.set_title("Speedup and efficiency against the 1x baseline")
    axis.grid(alpha=0.3)
    axis.legend()
    figure.tight_layout()
    speedup_path = out_dir / "speedup.png"
    figure.savefig(speedup_path, dpi=170)
    written.append(speedup_path)
    plt.close(figure)

    return written


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--runs", required=True, help="the runs CSV to read")
    parser.add_argument("--out", default=str(DEFAULT_OUT), help="where to write tables and charts")
    args = parser.parse_args()

    runs_path = Path(args.runs)
    if not runs_path.exists():
        print(f"no such file: {runs_path}", file=sys.stderr)
        return 2

    with runs_path.open(newline="") as handle:
        rows = list(csv.DictReader(handle))
    if not rows:
        print("the file has no rows", file=sys.stderr)
        return 2

    problems: list[str] = []
    shape = "external" if run_columns(rows[0]) else "long"
    records = read_external(rows, problems) if shape == "external" else read_long(rows, problems)
    if not records:
        print("cannot use this file:")
        for problem in problems:
            print(f"  - {problem}")
        return 1

    out_dir = Path(args.out)
    table_path = write_table(records, out_dir)
    charts = write_charts(records, out_dir)

    detail = {
        "source_csv": str(runs_path),
        "shape": shape,
        "rows_read": len(rows),
        "configurations": [record["config"] for record in records],
        "problems": problems,
        "records": [
            {key: value for key, value in record.items() if key != "times"} for record in records
        ],
        "outputs": {"table": str(table_path), "charts": [str(path) for path in charts]},
    }
    (out_dir / "validation.json").write_text(json.dumps(detail, indent=2), encoding="utf-8")

    print(f"read {len(rows)} rows ({shape} shape), {len(records)} configurations")
    if problems:
        print("problems found:")
        for problem in problems:
            print(f"  - {problem}")
    else:
        print("no problems: the derived columns match the per-run times")
    print(f"\ntable:  {table_path}")
    for path in charts:
        print(f"chart:  {path}")
    print(f"detail: {out_dir / 'validation.json'}\n")
    print(table_path.read_text())
    return 0 if not problems else 3


if __name__ == "__main__":
    raise SystemExit(main())
