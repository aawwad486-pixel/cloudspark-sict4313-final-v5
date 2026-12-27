# UML diagrams

These diagrams use the names in the code. The same content is drawn for the report by
`scripts/make_figures.py`, which writes the `.dot` files and the PNG files in `docs/figures/`.

**Solid** = ran for this submission. **Dashed grey** = the code or configuration is in the repository but
was never run (S3/MinIO storage, the Spark cluster, the worker-scaling harness).

## Packages

`web`, `core` and `runner` are logical groups of files inside `cloudspark/`; `jobs/` is a real subfolder.

```mermaid
flowchart TB
  subgraph CS["cloudspark/"]
    web["web<br/>app.py, templates/, static/"]
    runner["runner<br/>runner.py"]
    jobs["jobs/<br/>run_job, common, profiling, prep,<br/>supervised, kmeans, fpgrowth, timeagg"]
    core["core<br/>config, validate, storage, db, spark_session"]
  end
  scripts["scripts/<br/>prepare_dataset, run_pipeline,<br/>make_figures, build_report"]
  bench["bench/<br/>run_bench, make_input, analyze: not run<br/>fill_report: used for the 4.3 table"]
  deploy["deployment files, not run<br/>Dockerfile, docker-compose.yml, cloud_demo.sh,<br/>cloud_run.py, start_cluster.sh"]
  web --> runner
  web --> core
  web -->|job names, operation list| jobs
  runner -.->|spark-submit| jobs
  runner --> core
  jobs --> core
  scripts --> runner
  scripts --> core
  bench --> runner
  bench --> core
  bench --> jobs
  deploy -->|starts| web
  deploy -->|starts| bench
  classDef notrun fill:#f4f4f4,stroke:#8a8a8a,stroke-dasharray:5 4,color:#555
  class bench,deploy notrun
```

## Classes

The Python classes are `JobRunner`, `Database`, `Storage`, `LocalStorage`, `S3Storage`, `Settings` and
`JobContext`. The other boxes are modules or SQLite tables, as marked.

```mermaid
classDiagram
  class app_py {
    <<module>>
    +create_app(settings) Flask
  }
  class validate_py {
    <<module>>
    +detect_format(filename) str
    +validate(path, filename, max_mb) dict
  }
  class JobRunner {
    +settings : Settings
    +storage : Storage
    +db : Database
    +spark_submit : str
    +submit(job_type, dataset_id, params, created_by) dict
    +wait(job_id, timeout) dict
  }
  class Settings {
    <<dataclass>>
    +storage_backend : str
    +spark_master : str
    +max_concurrent_jobs : int
    +ensure_dirs()
  }
  class Database {
    +path : str
    +add_dataset()
    +update_dataset()
    +add_job()
    +update_job()
    +add_event()
    +list_jobs()
  }
  class Storage {
    <<interface>>
    +backend : str
    +save_file(local_path, key) int
    +fetch_to(key, dest) Path
    +list_keys(prefix) list
    +spark_uri(key) str
    +key_from_uri(uri) str
  }
  class LocalStorage {
    +root : Path
  }
  class S3Storage {
    <<written, not run>>
    +bucket : str
    +prefix : str
  }
  class datasets {
    <<SQLite table>>
    id, name, fmt, storage_key
    rows, cols, stage, parent_id
  }
  class jobs {
    <<SQLite table>>
    id, dataset_id, job_type, params
    state, started_at, finished_at
    error, metrics, log_path
  }
  class job_events {
    <<SQLite table>>
    job_id, ts, state, message
  }
  class run_job_py {
    <<module>>
    +main(argv) int
  }
  class JobContext {
    <<dataclass>>
    +spark : SparkSession
    +input_uri : str
    +output_uri : str
    +params : dict
    +timings : dict
    +mark(name, started)
  }
  class task_modules {
    <<six modules>>
    profiling, prep, supervised
    kmeans, fpgrowth, timeagg
    +run(ctx) dict
  }
  app_py ..> validate_py : calls
  app_py --> JobRunner : creates
  app_py --> Database : creates
  JobRunner --> Settings
  JobRunner --> Storage
  JobRunner --> Database
  JobRunner ..> run_job_py : spark-submit
  run_job_py ..> JobContext : creates
  run_job_py ..> task_modules : calls run
  Storage <|-- LocalStorage
  Storage <|.. S3Storage
  Database --> datasets : stores
  Database --> jobs : stores
  Database --> job_events : stores
  style S3Storage fill:#f4f4f4,stroke:#8a8a8a,stroke-dasharray:5 4
```

## Sequence: upload

```mermaid
sequenceDiagram
  autonumber
  actor User
  participant App as app.py (Flask)
  participant Val as validate.py
  participant DB as Database (SQLite)
  participant St as LocalStorage (data/store)
  participant Run as JobRunner
  User->>App: POST /datasets/upload
  App->>App: check extension
  App->>Val: validate(path, name, max)
  Val->>Val: check every CSV record
  alt file is not usable
    Val-->>App: ValidationError
    App-->>User: home page with the error message
  else file is accepted
    Val-->>App: format, columns, rows
    App->>DB: add_dataset(key="pending")
    App->>St: save_file(path, key)
    St-->>App: size
    App->>DB: update_dataset(key, size)
    App->>Run: submit("profile", id)
    Run->>DB: add_job(): queued
    Run-->>App: job
    App-->>User: dataset page
  end
```

## Sequence: submit and monitor a job

```mermaid
sequenceDiagram
  autonumber
  actor User
  participant App as app.py (Flask)
  participant Run as JobRunner
  participant DB as Database (SQLite)
  participant Spark as run_job.py (Spark local[2])
  participant St as LocalStorage (data/store)
  User->>App: POST /datasets/{id}/jobs
  App->>Run: submit(type, id, params)
  Run->>DB: add_job(): queued
  Run-->>App: job
  App-->>User: redirect to job page
  Note over Run: worker thread, one job at a time by default
  Run->>DB: update_job(): running
  Run-)Spark: spark-submit
  Spark->>St: read dataset
  Spark->>St: write Parquet output
  Spark->>St: save copy of result.json
  Spark-->>Run: exit code
  Run->>Run: read result JSON in data/logs
  Run->>DB: update_job(): completed or failed
  opt after a preparation job
    Run->>DB: add_dataset(stage="prepared")
  end
  User->>App: reload job page
  App->>DB: get_job(), job_events()
  App-->>User: state, results, download links
```

## Deployment

```mermaid
flowchart LR
  subgraph LOCAL["RAN: one machine, local storage (task results and screenshots)"]
    lb["Browser"] -->|HTTP| lf["Flask process<br/>port 8000"]
    lf -->|spark-submit| ls["Spark process<br/>PySpark 3.5.7, local[2]"]
    lp["run_pipeline.py<br/>full-dataset runs, 3.4"] -->|spark-submit| ls
    ls --> ld[("data/store, data/logs,<br/>docs/results, cloudspark.db")]
    lf --> ld
  end
  subgraph COLAB["RAN: Google Colab (synthetic benchmark only, 4.3)"]
    cn["colab_benchmark.ipynb<br/>no CloudSpark code"] --> cs["Spark 4.2.1, local[*]"] --> cr["runs_colab.csv"]
  end
  subgraph COMPOSE["NOT RUN: docker-compose.yml on one VM or Codespace"]
    da["app<br/>Flask + Spark driver"] -.->|spark-submit| dm["spark-master<br/>port 7077"]
    dm -.-> dw["spark-worker x N<br/>1 core each, default 2"]
    dw -.->|s3a://| ds[("minio<br/>S3 API, port 9000")]
    da -.->|"boto3, s3a://"| ds
  end
  classDef notrun fill:#f4f4f4,stroke:#8a8a8a,stroke-dasharray:5 4,color:#555
  class da,dm,dw,ds notrun
  style COMPOSE fill:#ffffff,stroke:#8a8a8a,stroke-dasharray:5 4
```
