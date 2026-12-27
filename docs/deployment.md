# Deployment

**Status:** none of the options below has been run for this submission. They are instructions, not a record
of a deployment.

## Option A - Docker Compose on one VM (recommended)

`docker-compose.yml` starts object storage (MinIO), a Spark standalone cluster and the web
application on one machine.

```bash
docker compose build
SPARK_WORKERS=2 docker compose up -d
# app:      http://<vm-ip>:8000
# spark ui: http://<vm-ip>:8080
# minio:    http://<vm-ip>:9001  (user/password from MINIO_ROOT_USER / MINIO_ROOT_PASSWORD)
```

Each worker is one container with one core, so a worker is a fixed unit of capacity. Master, workers
and app share the image built from `Dockerfile`, which includes the S3 connector. The app creates the
bucket on its first start.

### GitHub Codespaces, one command

Open <https://github.com/aawwad486-pixel/cloudspark-sict4313-final-v4>, **Code > Codespaces > ... > New with options**, choose the 4-core
machine, and in its terminal run:

```bash
bash scripts/cloud_demo.sh
```

It starts the cluster, downloads the dataset, runs the preparation and the four tasks through the web
interface, times two of them at 1, 2 and 4 workers, and packs logs, results and charts into
`cloud_evidence.zip`. The report should only quote results from that
file once the script has finished without a failed step. Stop the codespace afterwards: a running one uses the free monthly quota.

### Sizing

| Purpose | VM |
| --- | --- |
| Demo, course presentation | 2 vCPU, 4 GB |
| Scaling study to 4 workers | 4 vCPU, 16 GB |

## Option B - manual Spark standalone cluster

```bash
# on the master (the pip package of PySpark has no sbin/ scripts)
spark-class org.apache.spark.deploy.master.Master --host <master-ip> --port 7077
# on each worker
spark-class org.apache.spark.deploy.worker.Worker --cores 1 --memory 2g spark://<master-ip>:7077
```

Then run the app with:

```bash
export SPARK_MASTER=spark://<master-ip>:7077
export STORAGE_BACKEND=s3
export S3_BUCKET=... S3_ENDPOINT_URL=... S3_ACCESS_KEY_ID=... S3_SECRET_ACCESS_KEY=...
python -m flask --app cloudspark.app run --host 0.0.0.0 --port 8000
```

## Option C - managed Spark (Databricks, EMR)

The job code is plain PySpark and has no cluster-specific assumptions. Upload the repository,
install `requirements.txt`, and set `SPARK_MASTER` to the cluster manager your platform
exposes, or replace the `spark-submit` call in `cloudspark/runner.py` with the platform's
submit API. Storage is configured entirely through the `S3_*` variables.

## Notes

* With the `local` storage backend, Spark executors must share the filesystem with the driver.
  That works on one machine. A real cluster needs the `s3` backend.
* Every Spark configuration value is an environment variable (see `.env.example`), so the same
  image runs on a laptop and on a cluster without code changes.
