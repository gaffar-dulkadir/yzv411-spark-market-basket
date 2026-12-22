# Large Scale Market Basket and Product Recommendation System with Apache Spark

**Course:** YZV411E – Big Data Analytics  
**Team:** Azizagha Majidov (150230910), Gaffar Dulkadir (150210306), Hüseyin Korkut (150210314)

## Overview
An end-to-end distributed analytics pipeline built with **Apache Spark (PySpark)** and **Spark MLlib** on about 1.4 GiB of raw grocery data (**Instacart Market Basket Analysis** + **Amazon Grocery & Gourmet Food ratings**):

1. **ETL, Parquet & partitioning** (`01_etl_parquet.py`): reads the raw CSVs with **declared schemas** (bad rows counted, not silently dropped), unifies both sources into `(user_id, item_id, interaction, source)` and writes Parquet partitioned by `eval_set` / `source` (partition pruning). It measures hash-partition balance *before* writing, key-level skew, and a like-for-like CSV vs. Parquet benchmark (1:1 conversion, repeated runs).
2. **Market basket analysis** (`02_fpgrowth.py`): FP-Growth parameter sweep, product- and aisle-level rules, and a Spark-native holdout validation (rules broadcast to the baskets) on each user's last order. The main model is saved.
3. **Explicit ALS** (`03_als.py`): `rank`/`regParam` tuned with `TrainValidationSplit` on a sample of train, refitted on all of train; RMSE/MAE of the default, the tuned model and a mean-rating baseline on the same rows; cold-start breakdown and recommendation diversity.
4. **Next-basket ranking** (`07_als_implicit_ranking.py`): temporal train / validation / test split; implicit ALS grid (`rank`, `alpha`, `regParam`) selected on validation NDCG, then compared with popularity baselines on the test order with P@K, R@K, NDCG@K and MAP@K.
5. **Scaling benchmarks** (`04_run_benchmarks.sh`, `dataproc/run_benchmarks.sh`): 1 / 2 / 4 workers on one host and 1 / 2 / 4 executors on separate Dataproc VMs, repeated runs in shuffled order, Spark event logs → per-stage shuffle and GC metrics (`04b_parse_eventlogs.py`).
6. **Spark tuning** (`10_spark_tuning_experiments.py`): shuffle partitions × AQE, sort-merge vs. broadcast join, `toPandas` with and without Arrow, cache vs. re-read; physical plans saved with `explain("formatted")`.
7. **Single machine** (`08_single_node_baseline.py`): the same operations with pandas (default and pyarrow CSV engine) and Spark `local[*]`.
8. **Report data** (`05_plot_results.py`, `09_export_report_data.py`, `06_build_pptx.py`): figures, LaTeX macros/tables and the PowerPoint deck are generated from `outputs/`. No number is typed by hand.

Every parameter lives in [`scripts/settings.py`](scripts/settings.py) and can be overridden with an environment variable of the same name. A guided tour of the results is in [`notebooks/walkthrough.ipynb`](notebooks/walkthrough.ipynb).

---

## Project Structure

```text
.
├── Dockerfile                  # apache/spark:3.5.5-python3 + pandas + pyarrow, import check at build time
├── docker-compose.yml          # 1 Master + scalable Workers (ports bound to 127.0.0.1)
├── pyproject.toml / uv.lock    # Python dependencies (uv)
├── data/                       # NOT in git - see "Data"
│   ├── raw/instacart/*.csv
│   ├── raw/amazon/amazon_grocery_reviews.csv
│   ├── parquet/                # processed pipeline tables (partitioned by eval_set / source)
│   ├── parquet_raw/            # 1:1 Parquet copies used only by the format benchmark
│   └── models/                 # saved FP-Growth and ALS models
├── scripts/
│   ├── 00_setup.sh             # uv sync + portable JDK 17 in .jdk (no root)
│   ├── 00_download_data.sh     # fetch / verify raw data
│   ├── cluster.sh              # start/stop/status of a local Standalone cluster
│   ├── run_spark.sh            # run a step against the active master
│   ├── settings.py             # every parameter, overridable by environment variables
│   ├── common.py               # Spark session + banner, Java preflight, explain() capture, file helpers
│   ├── plot_style.py           # one colour palette and rcParams for all figures
│   ├── 01_etl_parquet.py
│   ├── 02_fpgrowth.py
│   ├── 03_als.py
│   ├── 04_benchmark_job.py / 04_run_benchmarks.sh / 04b_parse_eventlogs.py
│   ├── 05_plot_results.py      # figures + worker_benchmarks_with_speedup.csv
│   ├── 06_build_pptx.py        # PowerPoint deck from generated metrics
│   ├── 07_als_implicit_ranking.py
│   ├── 08_single_node_baseline.py
│   ├── 09_export_report_data.py # LaTeX macros/tables + metrics.json
│   ├── 10_spark_tuning_experiments.py
│   ├── bench_stats.py          # speedup / efficiency / Karp-Flatt aggregation
│   ├── dataproc/               # create / upload / submit / benchmark / delete on Google Cloud Dataproc
│   └── dev/                    # smoke test, synthetic data, Docker-only runners (docker_run.sh, run_benchmarks_docker.sh)
├── notebooks/walkthrough.ipynb # guided tour: settings, plans, saved models, results
├── outputs/                    # metrics (CSV/JSON), figures/, plans/, eventlogs/
├── report/                     # IEEE report (.tex) + generated/ + figures/
└── presentation/               # Beamer (.tex), .pptx, generated/, figures/
```

---

## Setup

```bash
./scripts/00_setup.sh          # creates .venv (uv) and downloads a portable JDK 17 into .jdk
```
Linux/macOS. On Windows use WSL2.

## Data

| Dataset | Source | Expected location |
|---|---|---|
| Instacart Market Basket Analysis | <https://www.kaggle.com/datasets/psparks/instacart-market-basket-analysis> | `data/raw/instacart/{orders, order_products__prior, order_products__train, products, aisles, departments}.csv` |
| Amazon Reviews 2023, Grocery & Gourmet Food, **0-core, rating only** | <https://amazon-reviews-2023.github.io/> | `data/raw/amazon/amazon_grocery_reviews.csv` (renamed; columns `user_id, parent_asin, rating, timestamp`) |

```bash
AMAZON_CSV_URL=<direct link from the Amazon Reviews 2023 page> ./scripts/00_download_data.sh
```
The script uses the Kaggle CLI for Instacart. It then checks that all files exist and prints their line counts.

---

## How to Run

### Quick check first: smoke test on synthetic data

```bash
docker build -t yzv411-spark:3.5.5 .   # also checks that pandas, pyarrow and pyspark import
./scripts/dev/smoke_test.sh            # every Spark step on ~600 synthetic users, small grids (~25 min)
```
Results go to `.spark-work/smoke/`; `data/` and `outputs/` are not touched. For a quick run on the real data, set `SAMPLE_FRACTION=0.05` (5% of the users).

### Option A: local Spark Standalone cluster (no root / Docker needed)

```bash
./scripts/cluster.sh start 2 2 2g             # 2 workers x (2 cores, 2 GB); UI: http://127.0.0.1:8080

./scripts/run_spark.sh scripts/01_etl_parquet.py
./scripts/run_spark.sh scripts/02_fpgrowth.py
./scripts/run_spark.sh scripts/03_als.py
./scripts/run_spark.sh scripts/07_als_implicit_ranking.py
./scripts/run_spark.sh scripts/10_spark_tuning_experiments.py
./scripts/cluster.sh stop

./scripts/04_run_benchmarks.sh                # REPEATS=3 by default; starts/stops its own clusters
./scripts/run_spark.sh scripts/08_single_node_baseline.py   # pandas + Spark local[*]

.venv/bin/python scripts/05_plot_results.py   # figures
.venv/bin/python scripts/09_export_report_data.py   # report/presentation numbers + figure copies
.venv/bin/python scripts/06_build_pptx.py     # PowerPoint deck
```

All parameters and their defaults are in `scripts/settings.py`. Frequently changed ones: `RUN_MODE` (`standalone` | `local` | `dataproc`), `SAMPLE_FRACTION`, `SHUFFLE_PARTITIONS`, `ALS_RANK_GRID` / `ALS_REG_GRID`, `IMPLICIT_RANK_GRID` / `IMPLICIT_ALPHA_GRID`, `EVAL_USERS`, `TOP_K`, `BENCH_REPEATS`; `REPEATS` sets the number of scaling runs in `04_run_benchmarks.sh`.

### Option B: Docker Compose

```bash
docker compose build
docker compose up -d --scale spark-worker=2

for step in 01_etl_parquet 02_fpgrowth 03_als 07_als_implicit_ranking; do
  docker exec -e SPARK_MASTER=spark://spark-master:7077 -e DATA_DIR=/data -e OUTPUT_DIR=/outputs \
    -e CHECKPOINT_DIR=/data/checkpoints \
    spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
    --driver-memory 3g /scripts/$step.py
done

docker compose down
```
Under `spark-submit` the driver JVM starts before the script runs. The driver memory must therefore be passed as `--driver-memory`; the value set in code is ignored. The scaling benchmark script (`04_run_benchmarks.sh`) drives the local Standalone cluster of Option A. For Docker, change `--scale spark-worker=1|2|4` and run `04_benchmark_job.py <workers> <rep>` manually.

### Option B2: every step in Docker, no local Java/Python (also on Windows)

```bash
docker build -t yzv411-spark:3.5.5 .
for step in 01_etl_parquet 02_fpgrowth 03_als 07_als_implicit_ranking 10_spark_tuning_experiments; do
  DRIVER_MEMORY=9g ./scripts/dev/docker_run.sh $step.py      # local[*]; give Docker >= 12 GB of memory
done
WORKER_MEMORY=2g EXECUTOR_MEMORY=1800m ./scripts/dev/run_benchmarks_docker.sh   # Standalone master + 1/2/4 workers in one container
DRIVER_MEMORY=3g ./scripts/dev/docker_run.sh 08_single_node_baseline.py
```
In `local[*]` mode the executors run inside the driver JVM, so the driver memory is the memory of the whole job. On Docker Desktop (Windows/macOS) the memory limit is set in its settings or, with WSL2, in `%USERPROFILE%\.wslconfig` (`[wsl2]` / `memory=12GB`).

### Option C: Google Cloud Dataproc

```bash
export PROJECT_ID=<your-project> BUCKET=<your-bucket>   # or edit scripts/dataproc/config.sh
./scripts/dataproc/create_cluster.sh       # 1 master + 4 workers, deletes itself after 2 h idle
./scripts/dataproc/upload_data.sh          # data/raw -> gs://$BUCKET/yzv411/data/raw
./scripts/dataproc/submit.sh 01_etl_parquet.py
./scripts/dataproc/submit.sh 03_als.py
./scripts/dataproc/run_benchmarks.sh       # 1/2/4 executors -> outputs/worker_benchmarks_dataproc.csv
./scripts/dataproc/delete_cluster.sh       # do not forget: a running cluster costs money
```
The same scripts run unchanged: `RUN_MODE=dataproc` lets `spark-submit` choose the master (YARN), data is read from and models are written to `gs://`, and each job copies its `outputs/` to the bucket.

### Walkthrough notebook

```bash
uv sync --extra notebook
.venv/bin/jupyter lab notebooks/walkthrough.ipynb
```

### Compiling the report and slides

Both `.tex` files `\input` the generated macros and tables, so run `09_export_report_data.py` first. Values not produced yet render as a red **??**.

```bash
cd report && pdflatex yzv411_final_report.tex && pdflatex yzv411_final_report.tex
cd presentation && pdflatex yzv411_presentation.tex
```
For Overleaf, upload the whole `report/` (or `presentation/`) folder, **including `generated/` and `figures/`**.

---

## Results

All results are produced by the scripts above and collected in `report/generated/metrics.json` after step 9. The numbers in the original submission came from an earlier version of the pipeline. The current code has been run end to end only on synthetic data (smoke test); the full-data runs and the Dataproc runs still have to be done before the numbers in the report are final.
