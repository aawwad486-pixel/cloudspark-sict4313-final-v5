# Using the service

## 1. Upload a dataset

Open the home page, choose a CSV, JSON or Parquet file and press **Upload and profile**.
The file is validated first (type, size, header, and that every CSV record has as many fields as the header) and rejected with a clear
message if it is not usable. Accepted files go to the configured storage (a local folder by default), and a
profiling job starts automatically.

The dataset page then shows the profile: rows, columns, dtypes, null count and ratio per
column, distinct values, min / max / mean / median for numeric columns, duplicate rows, the
time span, and ten sample rows.

## 2. Prepare the data

Tick the operations you want and press **Run preparation**. They run in the order shown:

1. cast columns to their real types
2. trim text and fill missing descriptions
3. filter out cancellations, returns and zero prices
4. drop rows without a customer id
5. de-duplicate identical order lines
6. add derived features (revenue, hour, weekday, month, cancellation flag)

The job page shows how many rows each step removed, the summary of the prepared data
(customers, orders, revenue, time span, remaining null ratios) and writes the prepared
dataset to storage. It then appears in the dataset list with the stage `prepared`.

## 3. Run an analytics job

From the dataset page, choose one of:

* **Supervised** — logistic regression predicting cancelled order lines. Parameters: max
  iterations. Output: AUC, accuracy, precision/recall/F1 at the default and best thresholds,
  confusion matrix, coefficients, and the scored test rows.
* **K-Means** — customer segmentation on RFM features. Parameters: k, or the option to choose k from 2 to 8 by silhouette. Output: silhouette,
  cluster sizes and profiles, and every customer's cluster.
* **FP-Growth** — products bought together. Parameters: minimum support and confidence.
  Output: frequent itemsets, association rules with support/confidence/lift, top products.
* **Time aggregation** — revenue, orders and seasonality by day, hour, weekday and month,
  plus the top countries by revenue.

Each result is shown on the job page and written to storage under `jobs/<job id>/`.

> FP-Growth cost grows very fast as support drops. Use 0.02 or higher on the full dataset;
> 0.005 can take many minutes and a lot of memory.

## 4. Track a job

The Jobs page lists every submission with its state (`queued`, `running`, `completed`,
`failed`), duration and Spark application id. A job page shows the state timeline, the
parameters, the stage-by-stage timings, the results, the outputs with download links, and the
Spark log. A failed job keeps its error message and the tail of the log.

## 5. Download results

Every output (Parquet folders, JSON result files) has a download link. A folder is delivered
as a zip archive.

## 6. Running and regenerating

```bash
pip install -r requirements.txt
cp .env.example .env
python scripts/prepare_dataset.py                    # downloads and converts Online Retail II
python -m flask --app cloudspark.app run --host 0.0.0.0 --port 8000
```

Producing the full-dataset results:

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

Cluster deployment on one VM (configuration provided, not deployed in this submission):

```bash
docker compose build && SPARK_WORKERS=4 docker compose up -d
```

Regenerating the figures, the benchmark table and charts, and this report:

```bash
python scripts/make_figures.py
python bench/fill_report.py \
    --runs docs/results/benchmark/runs_colab.csv
python scripts/build_report.py
```

Repository: <https://github.com/aawwad486-pixel/cloudspark-sict4313-final-v4>

Full instructions: `README.md`, `docs/usage.md`, `docs/deployment.md`, `docs/evaluation.md`.
