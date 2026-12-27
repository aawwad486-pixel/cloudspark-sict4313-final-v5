# Cloud-Based Parallel Data Processing Service

> **Submission status.** We could not activate Azure for Students, so there is no live cluster, no S3
> backend and no public deployment. The benchmark in `docs/results/benchmark/runs_colab.csv` was run on
> Google Colab (Spark 4.2.1) and times a synthetic linear-regression workload, not the four application
> jobs. The Docker Compose, MinIO and Codespaces setup below is provided, but this submission reports
> no results from it.

CloudSpark is a web application for running Apache Spark jobs on an uploaded dataset. It validates and
stores the file, profiles and cleans the data, runs four analytics jobs, and shows the results in the
browser. Storage can be a local folder or an S3-compatible service, and Spark can run locally or on a
standalone cluster, depending on the configuration. It is our project for *Cloud and Distributed
Systems (SICT 4313)* at the Islamic University of Gaza.

Repository: <https://github.com/aawwad486-pixel/cloudspark-sict4313-final-v4>

```
Browser  ->  Flask app  ->  spark-submit  ->  Spark, local[2]
                 |                                |
                 +--> storage: data/store <-------+
                 +--> SQLite registry (datasets, jobs, events); logs in data/logs

Configurable but not run: a Spark cluster (spark://...) and S3 / MinIO storage.
```

## What it does

| Requirement | Where it lives |
| --- | --- |
| Upload and validate CSV / JSON / Parquet, show basic file information | `cloudspark/validate.py`, `cloudspark/jobs/profiling.py` |
| S3 storage and Spark cluster support (configured, no cloud run reported) | `cloudspark/storage.py` (S3 / MinIO), `cloudspark/runner.py` (`spark-submit` to the cluster) |
| Job tracking: queued / running / completed / failed, times, error, log | `cloudspark/runner.py`, `cloudspark/db.py`, job page in the UI |
| Profiling (8 measures) and preparation (6 operations + summary) | `cloudspark/jobs/profiling.py`, `prep.py` |
| Four Spark analytics jobs (supervised, K-Means, FP-Growth, time aggregation) | `cloudspark/jobs/supervised.py`, `kmeans.py`, `fpgrowth.py`, `timeagg.py` |
| Performance study at 1 / 2 / 4 workers (script only, not yet run) | `bench/run_bench.py`, `bench/analyze.py` |
| UI: upload, operations, submit, track, results, download | `cloudspark/app.py`, `templates/` |
| Large public dataset, source documented | `scripts/prepare_dataset.py` (UCI Online Retail II) |
| Report, UML diagrams, usage instructions | `docs/` |

## Quick start (single machine)

```bash
git clone https://github.com/aawwad486-pixel/cloudspark-sict4313-final-v4.git
cd cloudspark-sict4313-final-v4

python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt          # Flask, PySpark 3.5.7, boto3, pandas, pyarrow
cp .env.example .env                     # local storage backend by default

python scripts/prepare_dataset.py        # downloads UCI Online Retail II -> data/raw/online_retail_ii.csv
python -m flask --app cloudspark.app run --host 0.0.0.0 --port 8000
```

Open <http://localhost:8000> and upload `data/raw/online_retail_ii.csv`. Profiling starts by itself;
preparation and the four analytics jobs are started from the dataset page.

Spark needs Java 17 on the machine running `spark-submit`. The app finds `spark-submit`
on `PATH`, or uses the copy inside the installed `pyspark` package.

## Cloud deployment

The compose file is meant for a single cloud VM or a GitHub Codespace (2 vCPU / 4 GB is enough for the demo,
4 vCPU for the scaling study):

```bash
docker compose build
SPARK_WORKERS=4 docker compose up -d     # MinIO + Spark master + 4 workers + the app

bash scripts/cloud_demo.sh               # or: all of it, tasks, benchmark and evidence, in one command
```

* Storage becomes S3-compatible object storage (MinIO in the compose file, or AWS S3 by
  setting `S3_ENDPOINT_URL=` empty and real credentials).
* `SPARK_MASTER=spark://spark-master:7077` makes every job run on the cluster, not locally.

Full instructions, including the manual (non-Docker) path, are in
[`docs/deployment.md`](docs/deployment.md).

## Performance study

```bash
# 1. cluster mode: 1, 2 and 4 workers, three runs each, two jobs
python bench/run_bench.py --mode cluster --configs 1,2,4 --scale 3 \
    --dataset s3a://cloudspark/cloudspark/datasets/<dataset id>/raw.csv

# 2. summary table, speedup, efficiency and the chart
python bench/analyze.py
```

This study has not been run for the report. Its output (`summary.csv`, `table.md`, `speedup.png`) goes to
`bench/results/`. The same harness runs in `--mode local` (`local[N]`) on a single machine; that is a pilot,
not a cluster study, and the report must say so.

## Filling the report's benchmark section

The reported numbers come from `runs_colab.csv`, produced on the Colab runtime:

```bash
python bench/fill_report.py --runs docs/results/benchmark/runs_colab.csv
```

It checks the file first (every run time is present, and the mean, standard deviation and speedup
match the run times), then writes `table.md`, `runtime.png` and `speedup.png` into
`docs/results/benchmark/`. The script does not fill in missing values.

Regenerating the report document:

```bash
python scripts/build_report.py
```

## Producing the report numbers

```bash
# profiling, preparation and the classifier use the raw file
python scripts/run_pipeline.py --dataset data/raw/online_retail_ii.csv --format csv \
    --jobs profile,prep,supervised

# the other three use the prepared data written by the first command
python scripts/run_pipeline.py --dataset docs/results/out-prep --format parquet \
    --jobs timeagg,kmeans
python scripts/run_pipeline.py --dataset docs/results/out-prep --format parquet \
    --jobs fpgrowth --params '{"min_support": 0.02}'
```

These commands run profiling, preparation and the four analytics jobs and write the results to
`docs/results/` (`profile.json`, `prep.json`, `kmeans.json`, `supervised.json`,
`timeagg.json`, `fpgrowth.json`). Each command also overwrites `summary.json` with its own jobs only.

## Project layout

```
cloudspark/
  app.py            Flask routes and pages
  runner.py         spark-submit launcher, state machine, logs
  storage.py        local + S3 object storage backends
  validate.py       upload validation and basic file information
  spark_session.py  Spark configuration (cluster master, s3a settings)
  db.py             SQLite registry (datasets, jobs, events)
  jobs/             Spark jobs: profiling, prep, supervised, kmeans, fpgrowth, timeagg
templates/ static/  UI
scripts/            dataset preparation, jar fetching, local cluster starter
bench/              performance study harness and analysis
docs/               usage, deployment, evaluation, UML (uml.md), report
tests/              smoke tests
```

## Tests

```bash
python tests/test_smoke.py
```

## Uploading the project to GitHub

The project has three files whose names start with a dot: `.gitignore`, `.dockerignore` and
`.env.example`. File managers often hide them, and a browser upload can leave them out. Check that all
three are in the repository; `git add -A` includes them.

## Data

UCI Machine Learning Repository, *Online Retail II* — 1,067,371 order lines from a UK online
retailer (2009-12-01 to 2011-12-09). DOI 10.24432/C5CG6D,
<https://archive.ics.uci.edu/dataset/502/online+retail+ii>. Downloaded automatically by
`scripts/prepare_dataset.py`; nothing large is committed to the repository.
