# Performance evaluation method

**Status:** this is the planned method. It has not been run for this submission. The reported
timings in `docs/results/benchmark/runs_colab.csv` are from a synthetic workload (report 4.3).

## What is measured

Two of the four tasks, run through the same entry point the web interface uses:

* `kmeans` - RFM aggregation, scaling and MLlib K-Means (k = 4).
* `supervised` - feature assembly and logistic regression on the cancellation label.

Levels: 1, 2 and 4 Spark workers of one core each. One untimed **warm-up** run per level, then
**three recorded runs**, each a new Spark application.

`compute_seconds` is the whole task inside Spark (session start, read, features, fit, evaluation,
write). It is the number used for speedup. `fit_seconds` is the model stage alone and `wall_seconds`
adds `spark-submit` and JVM start; both are kept in `runs.csv`.

## Keeping the comparison fair

* **Splittable input.** A multi-line CSV is read by a single task whatever the cluster size, so the
  dataset is converted once, before timing, to Parquet in 16 files.
* **Fixed partitioning.** 16 input files and 16 shuffle partitions at every level, adaptive execution
  off, so only the number of cores changes.
* **Workload size.** `--scale S` repeats every row S times (3 in `scripts/cloud_demo.sh`), so that the
  work is large compared with scheduling. State the scale next to the results.
* **Reported statistics:** mean, median, standard deviation, min and max.
* **Derived numbers:** speedup `S(n) = mean(1) / mean(n)`, efficiency `E(n) = S(n) / n`.

```bash
python bench/run_bench.py --mode cluster --configs 1,2,4 --scale 3 --dataset s3a://.../raw.csv
python bench/analyze.py
```

Workers in containers on one VM share its cores, memory and disk with the driver, the web app and
MinIO. With 4 workers on a 4-core VM this competition lowers the speedup; say so in the discussion.

## Tables from the Colab file

```bash
python bench/fill_report.py --runs path/to/runs.csv
```

The script reads one row per configuration, in the format of `runs_colab.csv`, and checks that:

* every row has a label and positive run times;
* the mean, standard deviation and speedup in the file match the run times.

The baseline is the first row, `1x (p=2)`. It is a partition setting, not one worker.

Problems are printed and saved in `validation.json`. The table is still written, so any gap can be seen. Outputs go to `docs/results/benchmark/`: `table.md`, `runtime.png`, `speedup.png`, `validation.json`.

## How to read the result

* Linear speedup means the job is CPU bound and partitions well.
* On a single machine, only levels up to the number of visible cores can scale; higher levels
  measure oversubscription, and the cost of that is exactly what efficiency at those levels shows.
* A serial stage (a collect, a single-file write, a small final aggregation) puts a floor under
  runtime that no number of workers removes.
* On separate machines each worker brings its own cores and memory, so the same jobs keep scaling
  past the core count of one box. The Docker Compose setup runs all workers on one VM, so it
  cannot show this.
