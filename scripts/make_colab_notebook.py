"""Build the corrected Colab benchmark notebook.

The first notebook measured four "levels" on a session built with local[*], which
is every core from the start: changing partitions afterwards does not change the
degree of parallelism, so the table never measured scaling. It also had no
warm-up, so the first 1x (p=2) run carried JVM and class-loading cost and
inflated the apparent speedup.

This notebook fixes both: one fresh Spark session per level, created with
local[1], local[2], local[4] and local[8], an untimed warm-up run before each
level, three measured runs per level, and the same 16 partitions everywhere so
the only variable is the number of cores. Every result line prints the machine
core count and the Spark version that produced it.

    python scripts/make_colab_notebook.py docs/benchmark/colab_benchmark_v2.ipynb
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

JOB_SOURCE = r'''
import os, sys, time
from pyspark.sql import SparkSession, functions as F
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.clustering import KMeans
from pyspark.ml.classification import LogisticRegression

JOB, DATA, MASTER, PARTS = sys.argv[1], sys.argv[2], sys.argv[3], int(sys.argv[4])

spark = (SparkSession.builder
         .appName("bench2-" + JOB)
         .master(MASTER)
         .config("spark.sql.shuffle.partitions", str(PARTS))
         .config("spark.ui.enabled", "false")
         .config("spark.driver.memory", "4g")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

df = (spark.read.option("header", "true").option("inferSchema", "true").csv(DATA)
      .withColumn("Quantity", F.col("Quantity").cast("int"))
      .withColumn("UnitPrice", F.col("UnitPrice").cast("double"))
      .withColumn("InvoiceDate", F.to_timestamp("InvoiceDate"))
      .withColumn("CustomerID", F.trim(F.col("CustomerID").cast("string")))
      .withColumn("Revenue", F.col("Quantity") * F.col("UnitPrice"))
      .withColumn("IsCancelled", F.when(F.col("InvoiceNo").cast("string").startswith("C") | (F.col("Quantity") < 0), 1).otherwise(0))
      .withColumn("Hour", F.hour("InvoiceDate"))
      .withColumn("DayOfWeek", F.dayofweek("InvoiceDate"))
      .withColumn("Month", F.month("InvoiceDate"))
      .withColumn("DescLen", F.length("Description"))
      .withColumn("AbsQty", F.abs(F.col("Quantity")).cast("double"))
      .withColumn("IsBulk", F.when(F.abs(F.col("Quantity")) >= 10, 1.0).otherwise(0.0))
      .repartition(PARTS).cache())
df.count()          # materialise before timing

cores = spark.sparkContext.defaultParallelism
cpu = os.cpu_count()
version = spark.version

if JOB == "kmeans":
    snap = df.select(F.max("InvoiceDate")).first()[0]
    base = df.filter((F.col("Quantity") > 0) & (F.col("UnitPrice") > 0) & F.col("CustomerID").isNotNull())
    rfm = (base.groupBy("CustomerID")
           .agg(F.datediff(F.lit(snap), F.max("InvoiceDate")).alias("Recency"),
                F.countDistinct("InvoiceNo").alias("Frequency"),
                F.sum("Revenue").alias("Monetary"),
                F.count("*").alias("Lines"))
           .na.drop())
    asm = VectorAssembler(inputCols=["Recency", "Frequency", "Monetary", "Lines"], outputCol="raw")
    sca = StandardScaler(inputCol="raw", outputCol="features", withMean=True, withStd=True)
    scaled = sca.fit(asm.transform(rfm)).transform(asm.transform(rfm)).repartition(PARTS).cache()
    scaled.count()
    t0 = time.time()
    KMeans(featuresCol="features", k=4, seed=42, maxIter=30).fit(scaled)
    elapsed = time.time() - t0
else:
    data = (df.filter(F.col("UnitPrice") > 0)
            .filter(F.col("AbsQty").isNotNull() & F.col("Hour").isNotNull() & F.col("DescLen").isNotNull())
            .withColumn("Label", F.col("IsCancelled").cast("double")))
    asm = VectorAssembler(
        inputCols=["AbsQty", "UnitPrice", "Hour", "DayOfWeek", "Month", "DescLen", "IsBulk"],
        outputCol="raw")
    sca = StandardScaler(inputCol="raw", outputCol="features", withMean=True, withStd=True)
    prep = sca.fit(asm.transform(data)).transform(asm.transform(data)).repartition(PARTS).cache()
    prep.count()
    train, test = prep.randomSplit([0.7, 0.3], seed=42)
    train = train.cache()
    train.count()
    t0 = time.time()
    LogisticRegression(featuresCol="features", labelCol="Label", maxIter=20, regParam=0.01).fit(train)
    elapsed = time.time() - t0

print("RESULT job=%s master=%s seconds=%.3f partitions=%d session_cores=%d machine_cpus=%d spark=%s"
      % (JOB, MASTER, elapsed, PARTS, cores, cpu, version))
spark.stop()
'''

RUNNER = r'''
# One fresh Spark session per level: local[1], local[2], local[4], local[8].
# Untimed warm-up before each level, then three measured runs.
# The only variable between levels is the number of cores: 16 partitions everywhere.
import csv, json, subprocess, time

JOBS = ["kmeans", "supervised"]
LEVELS = [1, 2, 4, 8]
PARTS = 16
RUNS = 3
DATA = "/content/data/bench.csv"
JOB_FILE = "/content/job_v2.py"

open(JOB_FILE, "w").write(JOB_SOURCE)

rows = []
for job in JOBS:
    for level in LEVELS:
        master = "local[%d]" % level
        cmd = ["spark-submit", "--master", master, JOB_FILE, job, DATA, master, str(PARTS)]
        warm = subprocess.run(cmd, capture_output=True, text=True)      # warm-up, not recorded
        if not any(line.startswith("RESULT ") for line in warm.stdout.splitlines()):
            print("WARMUP FAILED", job, master, (warm.stderr or "")[-300:].replace("\n", " "), flush=True)
        for run in range(1, RUNS + 1):
            started = time.time()
            proc = subprocess.run(cmd, capture_output=True, text=True)
            wall = time.time() - started
            hit = [line for line in proc.stdout.splitlines() if line.startswith("RESULT ")]
            fields = dict(part.split("=", 1) for part in hit[0].split()[1:]) if hit else {}
            rows.append({
                "job": job,
                "config": master,
                "run": run,
                "compute_seconds": fields.get("seconds", ""),
                "wall_seconds": round(wall, 3),
                "session_cores": fields.get("session_cores", ""),
                "machine_cpus": fields.get("machine_cpus", ""),
                "spark_version": fields.get("spark", ""),
                "partitions": fields.get("partitions", PARTS),
                "status": "completed" if hit else "failed",
            })
            print("RUN job=%s config=%s run=%d status=%s compute=%s wall=%.1f cores=%s cpus=%s spark=%s"
                  % (job, master, run, rows[-1]["status"], rows[-1]["compute_seconds"], wall,
                     rows[-1]["session_cores"], rows[-1]["machine_cpus"], rows[-1]["spark_version"]),
                  flush=True)

with open("/content/runs_v2.csv", "w", newline="") as handle:
    writer = csv.DictWriter(handle, fieldnames=list(rows[0].keys()))
    writer.writeheader()
    writer.writerows(rows)

print("=== RUNS_CSV ===", flush=True)
print(open("/content/runs_v2.csv").read(), flush=True)
print("=== DONE ===", flush=True)
'''

SETUP = r'''
# Environment and data. Prints everything the report's environment table needs.
import os, csv, platform, subprocess, sys, zipfile

cpu = os.cpu_count()
ram_gb = int([line for line in open("/proc/meminfo") if line.startswith("MemTotal")][0].split()[1]) / 1024 / 1024
print("MACHINE cpu_count=%s ram_gb=%.1f python=%s" % (cpu, ram_gb, platform.python_version()), flush=True)

subprocess.run([sys.executable, "-m", "pip", "install", "-q", "pyspark==3.5.7"], check=True)
import pyspark
java = subprocess.run(["java", "-version"], capture_output=True, text=True).stderr.splitlines()[0]
print("SPARK %s | %s" % (pyspark.__version__, java), flush=True)

os.makedirs("/content/data", exist_ok=True)
archive = "/content/data/or2.zip"
if not os.path.exists(archive):
    subprocess.run(["curl", "-sSL", "-o", archive,
                    "https://archive.ics.uci.edu/static/public/502/online+retail+ii.zip"], check=True)
if not os.path.exists("/content/data/online_retail_II.xlsx"):
    with zipfile.ZipFile(archive) as bundle:
        bundle.extract("online_retail_II.xlsx", "/content/data")

csv_path = "/content/data/retail.csv"
if not os.path.exists(csv_path):
    import openpyxl
    workbook = openpyxl.load_workbook("/content/data/online_retail_II.xlsx", read_only=True, data_only=True)
    rows = 0
    with open(csv_path, "w", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["InvoiceNo", "StockCode", "Description", "Quantity", "InvoiceDate",
                         "UnitPrice", "CustomerID", "Country"])
        for sheet in workbook.worksheets:
            iterator = sheet.iter_rows(values_only=True)
            next(iterator)
            for record in iterator:
                if record[0] is None:
                    continue
                moment = record[4].strftime("%Y-%m-%d %H:%M:%S") if hasattr(record[4], "strftime") else str(record[4])
                writer.writerow([record[0], record[1], str(record[2] or "").strip(), record[3], moment,
                                 record[5], "" if record[6] is None else record[6], record[7]])
                rows += 1
    print("DATASET rows=%d" % rows, flush=True)

LIMIT = 400000
bench = "/content/data/bench.csv"
if not os.path.exists(bench):
    with open(csv_path) as source, open(bench, "w") as target:
        for index, line in enumerate(source):
            if index > LIMIT:
                break
            target.write(line)
print("BENCH rows=%d" % (sum(1 for _ in open(bench)) - 1), flush=True)
'''


def build() -> dict:
    return {
        "nbformat": 4,
        "nbformat_minor": 0,
        "metadata": {
            "colab": {"provenance": []},
            "kernelspec": {"name": "python3", "display_name": "Python 3"},
            "language_info": {"name": "python"},
        },
        "cells": [
            {
                "cell_type": "markdown",
                "metadata": {},
                "source": [
                    "# PySpark scaling benchmark, corrected\n",
                    "\n",
                    "**Status: not run for this submission.** The report quotes `docs/results/benchmark/colab_benchmark.ipynb`.\n",
                    "\n",
                    "Two jobs at four parallelism levels. **One fresh Spark session per level**\n",
                    "(`local[1]`, `local[2]`, `local[4]`, `local[8]`), an **untimed warm-up** before each\n",
                    "level, then **three measured runs**. The input is repartitioned to **16 partitions**\n",
                    "at every level, so the only variable is the number of cores.\n",
                    "\n",
                    "The measured span is the model fit only. Every result line prints the machine core\n",
                    "count and the Spark version that produced it.\n",
                ],
            },
            {"cell_type": "code", "metadata": {}, "execution_count": None, "outputs": [],
             "source": [line + "\n" for line in SETUP.split("\n")]},
            {"cell_type": "code", "metadata": {}, "execution_count": None, "outputs": [],
             "source": ["JOB_SOURCE = " + json.dumps(JOB_SOURCE) + "\n"]},
            {"cell_type": "code", "metadata": {}, "execution_count": None, "outputs": [],
             "source": [line + "\n" for line in RUNNER.split("\n")]},
        ],
    }


def main() -> int:
    target = Path(sys.argv[1] if len(sys.argv) > 1 else "docs/benchmark/colab_benchmark_v2.ipynb")
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(build(), indent=1), encoding="utf-8")
    print(f"wrote {target}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
