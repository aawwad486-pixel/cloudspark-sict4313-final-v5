**The Islamic University of Gaza**

**Faculty of Information Technology**

**Cloud and Distributed Systems (SICT 4313)**

**SE/WE Course Project**

**Main Document**

for

**CloudSpark: a cloud-based parallel data processing service**

*Submitted to*

**Dr. Eng. Rebhi S. Baraka**

Submitted in Partial Fulfillment of the Requirements for

**Cloud and Distributed Systems — SICT 4313**

*By*

**Abdelrahman Zuhair Awad — 120221753**

**Nabhan Moeen Fathi Obeid — 120231147**

December 2026

```{=openxml}
<w:p><w:r><w:br w:type="page"/></w:r></w:p>
```

# Abstract

CloudSpark is a web application for uploading a dataset, cleaning it and running Apache Spark jobs on it
from the browser. We built it for the Cloud and Distributed Systems course and tested it with Online Retail
II, a public dataset of 1,067,371 order lines. It has four analytics tasks: a classifier for cancelled
orders, K-Means customer segmentation, FP-Growth market-basket analysis and revenue aggregation over time.

We designed it for a Spark cluster with S3-compatible storage, but we never ran it that way. All task
results in this report come from one machine, with Spark in local mode and files on the local disk. The
performance section does not time our four tasks either. It times a synthetic linear regression on Google
Colab at four partition counts.

<!-- TOC -->

**Table of Contents**

::: {custom-style="TOC 1"}
**Abstract**`<w:r><w:tab/></w:r>`{=openxml}2
:::

::: {custom-style="TOC 1"}
**Chapter 1. Project Plan**`<w:r><w:tab/></w:r>`{=openxml}3
:::

::: {custom-style="TOC 2"}
1.1 Project Overview`<w:r><w:tab/></w:r>`{=openxml}3
:::

::: {custom-style="TOC 2"}
1.2 Problem Statement`<w:r><w:tab/></w:r>`{=openxml}3
:::

::: {custom-style="TOC 2"}
1.3 Project Objectives`<w:r><w:tab/></w:r>`{=openxml}3
:::

::: {custom-style="TOC 2"}
1.4 Software Process Model`<w:r><w:tab/></w:r>`{=openxml}3
:::

::: {custom-style="TOC 2"}
1.5 Team Organization`<w:r><w:tab/></w:r>`{=openxml}4
:::

::: {custom-style="TOC 2"}
1.6 Risk Analysis`<w:r><w:tab/></w:r>`{=openxml}4
:::

::: {custom-style="TOC 2"}
1.7 Hardware and Software Resource Requirements`<w:r><w:tab/></w:r>`{=openxml}5
:::

::: {custom-style="TOC 2"}
1.8 Project Schedule`<w:r><w:tab/></w:r>`{=openxml}5
:::

::: {custom-style="TOC 1"}
**Chapter 2. System Requirements**`<w:r><w:tab/></w:r>`{=openxml}6
:::

::: {custom-style="TOC 2"}
2.1 System Overall Description`<w:r><w:tab/></w:r>`{=openxml}6
:::

::: {custom-style="TOC 2"}
2.2 Main Use Case Diagram`<w:r><w:tab/></w:r>`{=openxml}6
:::

::: {custom-style="TOC 2"}
2.3 System Specific Requirements`<w:r><w:tab/></w:r>`{=openxml}7
:::

::: {custom-style="TOC 2"}
2.4 List of Classes`<w:r><w:tab/></w:r>`{=openxml}9
:::

::: {custom-style="TOC 2"}
2.5 Non-Functional Requirements`<w:r><w:tab/></w:r>`{=openxml}9
:::

::: {custom-style="TOC 1"}
**Chapter 3. System Design**`<w:r><w:tab/></w:r>`{=openxml}10
:::

::: {custom-style="TOC 2"}
3.1 Application Architecture using Package Diagram`<w:r><w:tab/></w:r>`{=openxml}10
:::

::: {custom-style="TOC 2"}
3.2 Modules (Packages) Descriptions`<w:r><w:tab/></w:r>`{=openxml}11
:::

::: {custom-style="TOC 2"}
3.3 Dataset`<w:r><w:tab/></w:r>`{=openxml}12
:::

::: {custom-style="TOC 2"}
3.4 Spark Operations and Their Results`<w:r><w:tab/></w:r>`{=openxml}13
:::

::: {custom-style="TOC 1"}
**Chapter 4. System Implementation and Testing**`<w:r><w:tab/></w:r>`{=openxml}15
:::

::: {custom-style="TOC 2"}
4.1 Coding and Coding Standards`<w:r><w:tab/></w:r>`{=openxml}15
:::

::: {custom-style="TOC 2"}
4.2 System Testing`<w:r><w:tab/></w:r>`{=openxml}17
:::

::: {custom-style="TOC 2"}
4.3 Performance Evaluation`<w:r><w:tab/></w:r>`{=openxml}18
:::

::: {custom-style="TOC 1"}
**5. References**`<w:r><w:tab/></w:r>`{=openxml}20
:::

::: {custom-style="TOC 1"}
**Appendix. Submission Links**`<w:r><w:tab/></w:r>`{=openxml}20
:::

<!-- /TOC -->

# Chapter 1. Project Plan

## 1.1 Project Overview

CloudSpark puts a web interface in front of Spark. The user uploads a CSV, JSON or Parquet file. The
application validates it, stores it and starts a profiling job, which reports row and column counts, types,
missing and distinct values, numeric summaries and duplicates. The user can then clean the data and start
any of the four tasks from the same page.

Every job is a separate Spark application started with `spark-submit`. For each one the web application
records the state (queued, running, completed or failed), the start and finish times, the log and the
output location, so a result on the screen can be traced to the run that produced it.

The storage backend and the Spark master are set by configuration. We used a local folder and local mode.
The S3 storage code and the cluster files are in the repository, but we have not run the application with
them.

## 1.2 Problem Statement

Spark [3] is useful when a dataset is too large for a spreadsheet, but even a simple profile needs an
installed environment, a submitted job, its dependencies and a search through the logs.

A notebook makes the first step easier. After a few experiments, though, it is hard to say which file and
which parameters gave a certain number, and a failed job can look like a slow one unless something records
its status and start time.

The third problem is scaling. More parallelism does not always make a job faster, so the gain has to be
measured. We planned CloudSpark around these three points: run Spark jobs without writing code, keep a
record of every run, and measure the effect of parallelism.

## 1.3 Project Objectives

1. One interface to upload, validate and profile a dataset without writing code.
2. Store datasets and job outputs in cloud storage so they survive the application process and can be downloaded.
3. Execute the analytics with Spark on a cloud environment, not on the user's machine.
4. Implement at least four Spark tasks, including one supervised and one unsupervised, saving every output.
5. Track every job: state, start time, finish time, error message and history.
6. Measure the effect of parallelism on two tasks, with speedup and efficiency computed from measurements.
7. Deliver a documented, reproducible package: code, configuration, dataset source, results and report.

We set these objectives at the start and did not reach all of them. The table shows where each one stands at
submission.

| Objective | Outcome | What was done |
| ------------ | ------------- | -------------------------------------------------------------- |
| 1 | Met | Upload, validation and profiling work from the browser |
| 2 | Partly met | Files are kept outside the application process and can be downloaded, but in local storage. The S3 backend is written and has not been used with a real S3 or MinIO service |
| 3 | Not met | The four tasks ran in local mode on one machine. The cluster files were prepared but not run |
| 4 | Met | Four tasks implemented and run on the full dataset, with outputs saved |
| 5 | Met | Each job has a state, times, a log and an error message, kept in SQLite |
| 6 | Not met | Only a synthetic regression was timed. K-Means and the classifier were not |
| 7 | Met | Code, configuration, dataset script, results and this report are in the repository |

## 1.4 Software Process Model

We used an **incremental model** with five increments. The requirements came from the assignment brief and
were not expected to change, so the reason for the increments was to have something that runs at the end of
each step. The risky parts were submitting Spark jobs, building the MLlib pipelines and configuring a
cluster, and errors there only appear when the code runs.

Working this way also gave us a running version to take screenshots and results from. It did not work out
for the cluster: we wrote the configuration but never ran it on a cloud machine.

![Incremental process model used for the project](figures/process-model.png){width=6.5in}

## 1.5 Team Organization

We divided the work as follows.

| # | Name of Team Member | Main Responsibilities |
| ------ | -------------------------- | ------------------------------------------ |
| 1 | Abdelrahman Zuhair Awad — 120221753 | Project management, architecture, Spark job design, performance study, report |
| 2 | Nabhan Moeen Fathi Obeid — 120231147 | Web application, upload and validation, interface, testing |

## 1.6 Risk Analysis

| # | Risk Description | Probability | Impact | Rank | Risk Plan |
| ------ | ------------------------------ | ----------------- | ------------ | ------------ | ------------------------------------- |
| 1 | The cloud platform with credits (Azure for Students) cannot be activated because the university e-mail verification does not complete | High | High | 1 | Use a free cloud notebook runtime as the execution environment, document the substitution, and keep the deployment files ready for a real cluster |
| 2 | A Spark job fails only at runtime because of a library, Java or memory mismatch | High | High | 2 | Pin the Spark and Java versions, run the pipeline end to end on a small slice, and check the versions before every measurement |
| 3 | A measurement is invalid because the configuration changed more than one variable at a time | Mid | High | 3 | Fix the partitioning across configurations, exclude a warm-up run, take three runs, and record the environment with every run |
| 4 | The dataset is too large for the free runtime | Mid | Mid | 4 | Slice the input to a documented size for the timed runs and keep the full-dataset results separate |
| 5 | Uploaded files are malformed or hostile (wrong encoding, wrong delimiter, huge file) | Mid | Mid | 5 | Validate format, size and every CSV record before storing, and reject with a readable message |
| 6 | Job history is lost when the application restarts | Low | High | 6 | Keep the job registry in SQLite and write the state before and after every transition |
| 7 | The interface cannot show a result because the output file is large | Mid | Low | 7 | Store outputs as files, show a summary in the interface and offer the file for download |
| 8 | The team runs out of time before the report and the demonstration | Low | High | 8 | Write the report in parts, one chapter per increment, and take screenshots as each increment is finished |

Risk 1 happened: the Azure for Students account could not be activated, and we moved the performance test to
a free Google Colab runtime. We followed the plan for risk 3 only in part. The benchmark has three runs per
setting, but the number of partitions changed between settings, there was no warm-up run, and the notebook
recorded only the Spark version and not the number of cores. Section 4.3.4 explains the effect. Risk 5
happened too, because the first version of the validator accepted a malformed CSV file (4.2.1).

## 1.7 Hardware and Software Resource Requirements

**Hardware.** Development needs a laptop (x86-64, 8 GB RAM). The performance test used a free Google Colab
CPU runtime. The `docker compose` cluster would need one cloud VM, which we did not set up.

**Software.** The application uses Python 3.11+, PySpark 3.5.7, Java 17, Flask, pandas, matplotlib and
SQLite. Docker, Docker Compose and MinIO (or another S3-compatible store) are needed only for the cluster
and cloud-storage setup. The report is built with pandoc and LibreOffice.

## 1.8 Project Schedule

The schedule covers 16 weeks. The four Spark tasks have the most time, three weeks, and had to be finished
before the performance study.

### 1.8.1 Work Breakdown Structure

| # | Task Name | Expected Time | Preceding Task (s) |
| ------ | ------------------------------ | ------------ | ------------------ |
| 1 | Requirements analysis from the assignment brief | 2 weeks | — |
| 2 | Upload, validation and profiling increment | 2 weeks | 1 |
| 3 | Storage and job execution increment | 2 weeks | 2 |
| 4 | Data preparation operations | 1 week | 3 |
| 5 | Four Spark analytics tasks | 3 weeks | 3, 4 |
| 6 | Interface completion and result views | 2 weeks | 2, 5 |
| 7 | Cluster configuration and deployment files | 1 week | 3 |
| 8 | Performance study: harness, runs, analysis | 2 weeks | 5, 7 |
| 9 | Testing, documentation and report | 2 weeks | 6, 8 |

### 1.8.2 Gantt Chart and 1.8.3 Network Diagram

![Project schedule](figures/gantt.png){width=5.6in}

![Task dependencies](figures/network.png){width=6.6in}

# Chapter 2. System Requirements

## 2.1 System Overall Description

CloudSpark is for a single user and has no login. It covers four areas: ingestion (accepting, validating
and recording a file), preparation (profiling and cleaning), analytics (the four Spark tasks) and operations
(job state, logs and outputs).

The functional requirements come from the project brief, with the section of the brief in brackets:

* upload and validation of CSV, JSON and Parquet files (2.1);
* cloud storage, and execution as a submitted Spark job (2.2);
* job status, timings, errors and history (2.3);
* at least five measures computed with Spark and two data operations per dataset (2.4);
* at least four Spark tasks, one supervised and one unsupervised, with saved outputs (2.5);
* a performance evaluation of at least two tasks under different parallelism configurations (3).

We do not meet the cloud part of 2.2 or the evaluation in 3 (see 1.3).

## 2.2 Main Use Case Diagram

![Main use case diagram](figures/use-case.png){width=5.2in}

Every upload is validated, and a successful one starts the profiling job by itself. The user starts
everything else.

## 2.3 System Specific Requirements

All five scenarios have the actor **User** and priority **Must have (1)**.

| Scenario and description | Pre- and post-conditions | Normal flow | Alternative flow |
| ---------------------- | -------------------- | ------------------------------ | ------------------------------ |
| **1. Upload dataset** (2.3.1): the user uploads a file; the service validates it and stores it (in cloud storage when configured) | **Pre:** service running, storage reachable. **Post:** dataset stored, recorded and selectable for a job | Choose file and name; check extension and size; check every record against the header; store the file; record the dataset and show its summary | Extension not CSV, JSON or Parquet: rejected with accepted formats. CSV record does not match the header: rejected with its line number. Storage call fails: error shown |
| **2. Prepare data** (2.3.2): the service profiles the dataset and applies cleaning and transformation | **Pre:** dataset uploaded. **Post:** prepared dataset stored, summary visible | Select dataset and options; compute at least five measures; apply at least two operations; write dataset and summary; show summary and offer the file | A value cannot be cast: it becomes a missing value and the job does not fail. All rows removed: job completes and the summary shows zero rows |
| **3. Submit analytics job** (2.3.3): the user runs one of the four tasks on a dataset | **Pre:** dataset exists, Spark reachable. **Post:** job in history with a final state, outputs available | Select task and parameters; record job as queued; submit Spark application reading from storage; write outputs; record completion with timings and log; show results | Submission fails: job recorded failed with the error. Application exits non-zero: recorded failed with last log lines |
| **4. Monitor job status and history** (2.3.4): the user follows a running job and reviews runs | **Pre:** at least one job submitted. **Post:** every job's state known and openable | Open jobs view; see the latest jobs with their state and duration; open one for its times, parameters, log and outputs | Application restarted during a run: job shown with last recorded state and the log written before restart |
| **5. View and download results** (2.3.5): the user inspects a result and downloads the output | **Pre:** job completed. **Post:** result read and, if needed, downloaded | Interface shows the stored tables and metrics; user downloads the output file from storage | Output file missing from storage: the download returns a "not found" error |

The current code does not fully cover two of the alternative flows. If the storage call fails during an
upload, the user gets a server error, and the dataset record created just before it stays in the registry
with the storage key `pending`. If the application restarts while a job is running, the job stays in the
state "running", because nothing checks it at startup.

### 2.3.1.1 and 2.3.3.1 Sequence Diagrams

Both diagrams show the local setup that we ran. With S3 configured, `S3Storage` would take the place of
`LocalStorage`. In the second diagram the web interface answers as soon as the job is queued. The page does not
update itself, so the user reloads it to see later changes.

![Sequence diagram: upload](figures/sequence-upload.png){width=6.3in}

![Sequence diagram: submit and monitor a job](figures/sequence-job.png){width=6.3in}

## 2.4 List of Classes

The table uses the names in the code. The project has few Python classes: the pages are Flask functions and
each Spark task is a module with a `run` function, so the type column says what each item is.

| Class | Type | Responsibility |
| ----------------- | ---------- | ---------------------------------------------- |
| `create_app` (`app.py`) | Function | Creates the storage, database and runner; registers the routes for upload, datasets, jobs and downloads |
| `Settings` | Dataclass | Configuration read from environment variables |
| `validate`, `detect_format` (`validate.py`) | Functions | Check format and size and that every CSV record matches the header; report columns and rows; raise `ValidationError` |
| `Storage` | Class | Common interface: save, fetch, list and delete objects, and give the URI that Spark reads |
| `LocalStorage` | Class | `Storage` on a local folder; used for every run in this report |
| `S3Storage` | Class | `Storage` on S3 or MinIO through boto3; written, not run |
| `Database` | Class | SQLite registry with the tables `datasets`, `jobs` and `job_events` |
| `JobRunner` | Class | Queues a job, builds and starts `spark-submit`, records the states queued → running → completed or failed, keeps the log |
| `run_job.py` | Module | The program that `spark-submit` runs: creates the session, calls one task, writes the result JSON |
| `JobContext` | Dataclass | What a task receives: session, input and output location, parameters, stage timings |
| `profiling`, `prep` | Modules | The eight dataset measures; the six cleaning operations and the summary |
| `supervised`, `kmeans` | Modules | Features, logistic regression and threshold sweep; RFM features, scaling, K-Means, optional choice of k by silhouette |
| `fpgrowth`, `timeagg` | Modules | Baskets, frequent itemsets and rules; revenue by day, hour, weekday, month and country |
| `fill_report.py` | Script | Checks the Colab file and writes the table and charts of 4.3 |
| `run_bench.py`, `analyze.py` | Scripts | Timing of K-Means and the classifier at 1, 2 and 4 workers; written, not run |

## 2.5 Non-Functional Requirements

| Attribute | Requirement |
| --------------- | ---------------------------------------------------- |
| Usability | A new user must be able to upload, profile and run a task without writing code, from a browser |
| Performance | Profiling the full 1,067,371-row dataset must complete in under a minute on the reference environment; a single analytics task must complete in under two minutes |
| Reliability | A failed job must stay in the history, marked as failed and with its log |
| Traceability | Every job record must keep the dataset, the parameters and the timings that produced its result |
| Portability | The same code must run against local storage and against S3-compatible storage, and against a local Spark master and a cluster master, by configuration only |
| Maintainability | Each Spark task must be a separate module with a single entry point, so a task can be added without touching the runner |
| Security | Uploaded files are validated before storage; no real credentials are stored in the repository; configuration is read from the environment |
| Reproducibility | The dataset source, the versions and the exact commands must be documented so the results can be regenerated |

The performance limits can be checked against the runs in 3.4: profiling took 28.5 s and the slowest task
89.9 s, so both are inside the limits. These times start when the job program starts and leave out the launch
of `spark-submit`. Portability is only half tested. We ran the local settings, and we have no run with S3 or a
cluster.

# Chapter 3. System Design

## 3.1 Application Architecture using Package Diagram

In the diagrams of this chapter, solid blue parts ran for this report. Dashed grey parts are in the
repository but were never run.

![Package diagram](figures/package-diagram.png){width=5.8in}

![Data flow of a job in the local setup](figures/architecture.png){width=6.8in}

The web process never runs a Spark job itself. An uploaded file reaches Flask, `validate.py` checks it, and
the storage backend writes it to a local folder. When the user starts a job, the runner adds it to the
registry and starts `spark-submit` as a separate process with the location of the dataset and the parameters.

Spark reads the file, runs the task and writes the output as Parquet files. The metrics go to a JSON file.
When the process ends, the runner checks the exit code and the JSON file and marks the job completed or
failed. The job page is built from the registry, so it still opens after a restart. A Spark job that crashes
does not take the web application down with it.

![Deployment: what ran and what did not](figures/deployment.png){width=6.6in}

The task results came from the "one machine" box. The master was `local[2]`, so the driver and the tasks shared one
process and used two threads. The Colab notebook is separate and does not load any CloudSpark code. The dashed
box is what `docker-compose.yml` describes: the application, a Spark master, one-core workers and MinIO, all
on one VM. We have no run of it.

## 3.2 Modules (Packages) Descriptions

`web`, `core` and `runner` are logical groups of files in the `cloudspark` folder. `jobs` is a subfolder of it, and
`bench` and `scripts` are separate folders.

| Package | Role | Classes (2.4) |
| ------------ | ------------------------------------------------------- | ------------------------------ |
| web | Flask pages for upload, summary, preparation, submission, status, results and download (`app.py`, `templates/`, `static/`) | `create_app` |
| core | Configuration, validation, storage, registry and the Spark session settings (`config.py`, `validate.py`, `storage.py`, `db.py`, `spark_session.py`) | `Settings`, `Storage` and its two backends, `Database` |
| runner | Turns a job request into `spark-submit` and follows the process (`runner.py`) | `JobRunner` |
| jobs | The program that `spark-submit` runs, and one module per job | `JobContext`, `run_job.py`, six job modules |
| bench | Table and charts of 4.3; harness for timing the tasks on workers (not run) | `fill_report.py`, `run_bench.py`, `analyze.py` |
| scripts | Dataset preparation, full-dataset runs, figures and report build | scripts only |

![Class diagram of the main classes](figures/class-diagram.png){width=6.6in}

`LocalStorage` and `S3Storage` implement the same operations of `Storage`, so the rest of the application does not
depend on which one is in use. The diagrams are also in `docs/uml.md` in Mermaid format.

## 3.3 Dataset

| Property | Value |
| --------------- | ---------------------------------------------- |
| Name | Online Retail II |
| Source | UCI Machine Learning Repository, DOI 10.24432/C5CG6D, <https://archive.ics.uci.edu/dataset/502/online+retail+ii> |
| File | `online_retail_II.xlsx` (two sheets, converted to CSV for Spark) |
| Rows | 1,067,371 order lines |
| Columns | InvoiceNo, StockCode, Description, Quantity, InvoiceDate, UnitPrice, CustomerID, Country (8) |
| Period | 2009-12-01 to 2011-12-09 |
| Distinct invoices | 53,628 |
| Distinct products | 5,305 |
| Distinct customers | 5,942 (identified by CustomerID) |
| Countries | 43 |
| Duplicate lines | 34,335 |
| Missing CustomerID | 22.77% of lines |
| Nature | Real retail transactions of a UK online giftware retailer; cancellations are marked by an invoice number starting with C and by negative quantities |

We chose Online Retail II [1] because one file works for all four tasks. Cancelled lines give the classifier
a label, customer numbers allow segmentation, each invoice is a basket, and the dates cover two years.

It also needs cleaning: more than a fifth of the lines have no customer number, some are returns with
negative quantities, and there are exact duplicates. One machine can handle a million rows, so we do not
claim that this dataset needs a cluster.

## 3.4 Spark Operations and Their Results

These results come from runs on the full dataset on 24 December 2026, with Spark master `local[2]`. We
started them from the command line with `scripts/run_pipeline.py`, which runs the same job modules as the web
interface, and saved them as JSON files in `docs/results/`. They have nothing to do with the Colab benchmark in
4.3. After that date we fixed some code, including how quotation marks in CSV files are read, and we did not
repeat the runs.

### 3.4.1 Profiling and preparation

Profiling took 28.5 s and produced 8 measures: 1,067,371 rows, 8 columns, the column types, 34,335 duplicate
lines, 22.77% missing CustomerID, the distinct counts (5,942 customers, 53,628 invoices, 5,305 products and 43
countries), numeric summaries and the date span.

Preparation applied six operations in 47.0 s, three of which removed rows:

* the filter for cancellations, returns and zero prices removed 25,700 lines;
* dropping lines without a customer number removed 236,122;
* removing duplicates took out another 26,126.

This leaves 779,423 lines, 5,878 customers and 36,969 invoices, with a total revenue of 17,374,252.42. Most of
the removed lines had no customer number. Many of those are real sales, so the total is lower than the
shop's actual revenue. Fewer duplicates were removed than the 34,335 found in profiling, mainly because the
first two filters had already dropped some of them.

### 3.4.2 Supervised learning: cancellation classifier

The classifier is a logistic regression that predicts whether an order line was cancelled or returned. It
uses the raw dataset, because preparation removes the lines it has to learn from. The features describe the
line (quantity, price, time, length of the description) and the history of the customer and the product, such
as how often their lines were cancelled. The history is calculated from the training rows only. We trained on
747,628 lines, 2.14% of them cancelled, and tested on 319,738. The run took 89.9 s.

The **AUC is 0.855**, so a cancelled line usually gets a higher score than a completed one. The accuracy of
0.978 says little, because a model that always answers "not cancelled" would reach the same value on this
test set. At the default threshold of 0.5 the classifier finds only 477 of the 6,924 cancelled lines: a
recall of 0.069 with a precision of 0.429.

A lower threshold finds more. The best F1 in our sweep is 0.259 at a threshold of 0.05, with a recall of 0.356
and a precision of 0.203. That was also the lowest threshold we tried, so the best one may be lower.

We would not use this model to block orders. It might help to rank lines for checking, but it needs a
stricter test first. We split the data by line, so lines of one invoice can be in both parts, and the AUC may
be too optimistic. The saved result file also calls the model "class-weighted", but the current code uses no
class weights. We have not repeated the run to check that label.

### 3.4.3 Unsupervised learning: K-Means customer segmentation

For each customer in the prepared data we computed the recency, the number of orders, the total spent and the
number of lines. We scaled the four values so that the amount spent would not dominate the distances, and
clustered them with K-Means. The run used the default k = 4 and did not try other values. It took 40.4 s and
reached a silhouette of 0.560.

The 5,878 customers fell into groups of 2,068, 3,801, 3 and 6. The two large groups differ mainly in recency:
the first last bought on average 455 days before the end of the data, the second 63 days, and the second also
orders more often. The two small groups have nine customers together and about 12% of the revenue. They are
probably wholesale buyers, but the dataset does not say so.

So the result is a split between active and inactive customers, plus a few extreme accounts, and nothing here
shows that four is the best number of clusters. The interface can now fit k = 2 to 8 and keep the k with the
highest silhouette. We added that option after this run and have no full-dataset result for it.

### 3.4.4 FP-Growth association rules

Here an invoice is a basket and a product is an item. We used the FP-Growth implementation in MLlib, based on
the algorithm in [5], on the prepared data, and kept only invoices with at least two products. With a minimum
support of 0.02 and a minimum confidence of 0.3, the job read 33,830 baskets and 4,616 products and found 269
frequent itemsets and 68 rules in 39.5 s.

The rule with the highest lift goes from the green Regency teacup and saucer to the roses Regency teacup and
saucer, with a confidence of 0.80 and a lift of 25.3. So 80% of the invoices with the green design also contain
the roses one, about 25 times the rate we would expect if the two were independent. They belong to the same
product range, so this is not surprising. The rule does not show that promoting one would sell the other.

### 3.4.5 Time-based aggregation

This task sums the revenue of the prepared data by day, month, hour, weekday and country. It took 39.4 s and
covers 604 days, 25 months and 36,969 invoices.

Revenue is highest in the hour from 12:00 and on Thursdays. Saturday has only 30 invoices, all from 5 December
2009, so this data has almost no Saturday sales. The United Kingdom accounts for 82.8% of the revenue. The last
month stops at 9 December 2011 and should not be compared with full months.

# Chapter 4. System Implementation and Testing

## 4.1 Coding and Coding Standards

The application is written in Python, and PySpark does all the analytics on the full dataset. Each Spark task
is a module with the same `run` function, so adding a task does not change the runner. The storage type, the
Spark master and the credentials are read from environment variables. The only password in the repository is
the placeholder default for MinIO in `docker-compose.yml`, which has to be changed before any real use.

Every change of job state is written to SQLite when it happens. Every module starts with
a docstring, and we added comments where the reason for a step is not clear from the code. The task results in
this report were copied from the JSON files that the jobs wrote.

### 4.1.1 Implementation snapshots

`app.py` rejects an unknown file extension right away, and `cloudspark/validate.py` checks it again:

```python
def detect_format(filename: str) -> str:
    suffix = Path(filename).suffix.lower()
    if suffix not in SUPPORTED:
        raise ValidationError(
            f"unsupported file type {suffix or '(none)'} - upload CSV, JSON or Parquet"
        )
    return SUPPORTED[suffix]
```

The extension only decides which reader to use. For a CSV, the validator then opens the file and compares the
number of fields in every record with the header.

`cloudspark/runner.py` handles the jobs. It records the job and passes it to a small pool of worker threads.
The worker builds the `spark-submit` command, waits for it to finish and saves the final state and the log. The
default is one job at a time, because two Spark applications on one machine would compete for memory.

The screenshots show a 20,000-line sample, so their numbers differ from the full-dataset results in 3.4. The
K-Means job in the last one was started on the raw sample; the task drops cancelled lines and lines without a
customer number itself. We took them on 24 December, before the last fixes, so some interface text and the
quotation marks in the sample rows differ from the current code.

![Application overview](figures/ui-overview.png){width=3.9in}

![Dataset profile and preparation](figures/ui-dataset.png){width=3.9in}

![Completed K-Means job](figures/ui-job.png){width=3.9in}

## 4.2 System Testing

**Unit level.** A smoke suite of 9 tests covers validation, the registry, local storage, the download links,
the hiding of credentials in logs and the list of preparation operations. All of them pass. They need the
PySpark package installed but never start a Spark session, so they say nothing about the analytics code.

**System level.** We ran the full pipeline on a 20,000-line slice and checked that every job reached `completed`
and wrote its output.

**Acceptance level.** We went through the requirements by hand in the browser, except the ones that need a
cloud service. The screenshots are in `docs/figures/`. The full-dataset values in tests 4 to 8 are the ones from
the command-line runs in 3.4.

### 4.2.1 Test Cases

| # | Function | Test steps and data | Expected results | Actual results | Status |
| ------ | ------------------ | ---------------------------------- | -------------------------- | -------------------------- | ----------- |
| 1 | Upload valid CSV | Upload the dataset file; data: `online_retail_ii.csv`, 1,067,371 rows | File accepted, dataset recorded, summary shown | As expected | Pass |
| 2 | Upload unsupported format | Upload a `.txt` file; data: `notes.txt` | Rejected with the accepted formats | As expected | Pass |
| 3 | Upload malformed CSV | Upload a CSV whose header and rows disagree; data: rows with missing or extra fields | Rejected with the reason | First run: file accepted. After the fix: rejected with the line number and field counts | Pass after fix |
| 4 | Profile dataset | Run profiling on the full dataset; data: full dataset | At least five measures shown and saved | 8 measures, 28.5 s | Pass |
| 5 | Prepare dataset | Run the preparation operations; data: full dataset | Invalid rows and duplicates removed, prepared file saved | 1,067,371 to 779,423 lines | Pass |
| 6 | Supervised task | Submit the classifier; data: raw dataset | Metrics saved and shown | AUC 0.855 | Pass |
| 7 | Unsupervised task | Submit K-Means; data: full dataset after preparation | Clusters and silhouette saved and shown | k = 4, silhouette 0.560 | Pass |
| 8 | FP-Growth task | Submit with support 0.02; data: full dataset | Itemsets and rules saved and shown | 269 itemsets, 68 rules | Pass |
| 9 | Time aggregation | Submit the aggregation; data: full dataset after preparation | Daily, monthly, hourly and country tables saved | As expected | Pass |
| 10 | Job monitoring | Open the jobs view during and after a run; data: any job | State, start time, finish time and log visible | As expected | Pass |
| 11 | Failure handling | Submit a job with an unreachable dataset key; data: invalid key | Job recorded as failed with its log | As expected | Pass |
| 12 | Download output | Follow the download links of a job page; data: one output file and one output folder | The file, and the folder as a zip, are downloaded | First run: error 404. After the fix: both downloaded | Pass after fix |

Tests 3 and 12 failed the first time. In test 3 the validator read only a sample of the file and did not
count the fields, so it accepted a damaged file. It now checks every record. In test 12 the job page linked to
the full storage address of the output, but the download page expected a relative key, so a completed job
had a result that could not be downloaded.

All tests ran on one machine. We did not test several users at once, S3 storage or a Spark cluster.

## 4.3 Performance Evaluation

### 4.3.1 Method

This is a **synthetic benchmark**. It does not time any of the four CloudSpark tasks and does not use Online
Retail II. We had planned to time K-Means and the cancellation classifier at several levels of parallelism,
but we did not run that study.

The notebook generates 200,000 rows with two random features and a numeric label. Each timed run computes the
mean of the label and fits an MLlib `LinearRegression` with `maxIter` set to 5. We changed the number of DataFrame
and shuffle partitions: 2, 4, 8 and 16, labelled `1x (p=2)`, `2x (p=4)`, `4x (p=8)` and `8x (p=16)`. The data was
repartitioned and cached before the timer started, and each setting was run three times. The baseline is
`1x (p=2)`, which means 2 partitions and not one worker or one core.

The notebook is `docs/results/benchmark/colab_benchmark.ipynb`. The table in 4.3.3 has the values of its output
file, `runs_colab.csv`. The notebook computed the mean, standard deviation, speedup and efficiency before it
rounded the run times, so recalculating them from the table can change the last digit.

### 4.3.2 Environment

| Property | Value |
| --------------- | ---------------------------------------------- |
| Platform | Google Colab, CPU runtime (free tier) |
| Spark version | 4.2.1 (printed by the notebook) |
| Spark master | `local[*]`, one machine; the notebook did not print the number of cores |
| Partition settings | 2, 4, 8 and 16 |
| Runs per setting | three, with no untimed warm-up run |
| Benchmark data | 200,000 synthetic rows generated in the notebook |
| Cloud cluster | none |
| Billing | none; the free tier was used |

The application is fixed to PySpark 3.5.7, the version of the documentation in [2]. The notebook did not fix a
version and got Spark 4.2.1, so these timings apply to 4.2.1 only.

We used Google Colab [7] because the **Azure for Students** account could not be activated: the university
e-mail verification did not complete.

### 4.3.3 Results

| Config | Runs | Run1 | Run2 | Run3 | Mean | Std | Speedup | Eff. |
| ---------------- | --------- | --------- | --------- | --------- | --------- | --------- | ----------- | --------- |
| 1x (p=2) | 3 | 5.339 | 1.666 | 1.184 | 2.730 | 2.272 | 1.000 | 1.000 |
| 2x (p=4) | 3 | 1.377 | 1.581 | 1.195 | 1.384 | 0.193 | 1.972 | 0.986 |
| 4x (p=8) | 3 | 2.282 | 1.166 | 1.158 | 1.535 | 0.647 | 1.778 | 0.445 |
| 8x (p=16) | 3 | 1.487 | 1.384 | 1.372 | 1.414 | 0.063 | 1.930 | 0.241 |

All times are in seconds, and Std is the sample standard deviation. Speedup is `S(n) = mean(1x) / mean(n)` and
efficiency is `E(n) = S(n) / n`, where `n` is the factor in the configuration label.

![Mean execution time per configuration, with standard deviation](results/benchmark/runtime.png){width=4.3in}

![Speedup and efficiency against the 1x baseline](results/benchmark/speedup.png){width=3.2in}

![The benchmark running on Google Colab](figures/benchmark-colab-run.png){width=4.3in}

### 4.3.4 Discussion

By the means, going from 2 to 4 partitions almost halves the time, from 2.730 s to 1.384 s: a speedup of 1.972
with an efficiency of 0.986. More partitions do not help further. `4x` took 1.535 s (speedup 1.778, efficiency
0.445) and `8x` took 1.414 s (speedup 1.930, efficiency 0.241).

We do not believe the first step is a real doubling. The three `1x` runs took 5.339 s, 1.666 s and 1.184 s. The
slow first run causes the standard deviation of 2.272 s and raises the baseline for every other setting. It
was the first timed run in the notebook and we had no warm-up run, so start-up cost is the likely reason.

The medians depend less on one slow run. They are 1.666, 1.377, 1.166 and 1.384 s, which gives speedups of about
1.21 for `2x`, 1.43 for `4x` and 1.20 for `8x`. By the mean `2x` is best, by the median `4x` is best, and three runs are
not enough to decide.

The efficiency is not an efficiency per core or per worker. We divided by the partition factor, and the number
of cores was the same in every setting. The runs are also short, from about one to five seconds, and a good
part of that is probably scheduling and driver work.

For this small workload on one machine, going beyond 4 partitions gave no clear benefit. The benchmark does not
tell us how K-Means or the classifier would scale, or what would happen on a cluster.

### 4.3.5 Limitations of the Evaluation

* **No cluster was measured.** The four settings are partition counts inside one Colab machine, not worker
  nodes. We had no paid or credit-backed cluster.
* **S3 storage was not used.** The code for `s3a://` and its configuration are in the repository, but we had no S3
  account. The task runs in 3.4 used the local filesystem.
* **The application was not deployed.** It ran locally and has no public URL. Only the benchmark notebook ran
  on Colab.
* **The runs are short and there are only three per setting.** Fixed costs and the state of a shared free
  runtime can change them, so we give every run and the standard deviation.
* **Only one data size was used.** All settings had 200,000 rows, so we cannot say how the effect of
  partitioning changes with more data.
* **The workload is synthetic.** It says nothing about the runtime of the four CloudSpark tasks, so the
  requirement to evaluate two of them is not met.

# 5. References

[1] UCI Machine Learning Repository. *Online Retail II* [Dataset]. 2019. DOI 10.24432/C5CG6D.
<https://archive.ics.uci.edu/dataset/502/online+retail+ii>

[2] Apache Spark. *Spark 3.5 Documentation* — SQL, MLlib, RDD Programming Guide.
<https://spark.apache.org/docs/3.5.7/>

[3] Zaharia, M., Xin, R., Wendell, P. et al. "Apache Spark: a unified engine for big data
processing." *Communications of the ACM* 59.11 (2016): 56-65.

[4] Kleppmann, M. *Designing Data-Intensive Applications*. O'Reilly Media, 2017.

[5] Han, J., Pei, J., Yin, Y. "Mining frequent patterns without candidate generation." *Proceedings
of the 2000 ACM SIGMOD International Conference on Management of Data*, 2000: 1-12.

[6] Dean, J., Ghemawat, S. "MapReduce: simplified data processing on large clusters."
*Proceedings of OSDI 2004*: 137-150.

[7] Google Colab. *Colab documentation*. <https://colab.research.google.com/>

# Appendix. Submission Links

| Item | Status of the link |
| --------------- | ---------------------------------- |
| GitHub repository | <https://github.com/aawwad486-pixel/cloudspark-sict4313-final-v4> |
| Working application | **Not available.** The application runs locally; there is no public deployment. |
| Demonstration video (5–7 minutes) | <https://youtu.be/RUe13n0Qi6Y?feature=shared> Recorded before the fixes to test cases 3 and 12 (4.2.1), so it may show the earlier version. |
| Cluster and S3/MinIO run | **Not done.** `docker-compose.yml` and `scripts/cloud_demo.sh` are provided, but no result from them is reported. |
| Timing of K-Means and the classifier | **Not done.** Section 4.3 reports the synthetic Colab benchmark only. |

`README.md` and `docs/usage.md` give the steps for running the project.