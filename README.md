# Large Scale Market Basket and Product Recommendation System with Apache Spark

**Course:** YZV411E – Big Data Analytics  
**Team:** Azizagha Majidov (150230910), Gaffar Dulkadir (150210306), Hüseyin Korkut (150210314)

## Overview
An end-to-end distributed analytics pipeline built with **Apache Spark (PySpark)** and **Spark MLlib** on about 1.4 GiB of raw grocery data (**Instacart Market Basket Analysis** + **Amazon Grocery & Gourmet Food ratings**):

1. **ETL, Parquet & partitioning** (`01_etl_parquet.py`): cleans and types the raw CSVs and unifies both sources into `(user_id, item_id, interaction, source)`. It measures hash-partition balance *before* writing, key-level skew, and a like-for-like CSV vs. Parquet benchmark (1:1 conversion, repeated runs).
2. **Market basket analysis** (`02_fpgrowth.py`): FP-Growth parameter sweep, product- and aisle-level rules, and holdout validation of the rules on each user's last order.
3. **Explicit ALS** (`03_als.py`): RMSE/MAE against a mean-rating baseline, cold-start breakdown, and recommendation diversity.
4. **Next-basket ranking** (`07_als_implicit_ranking.py`): temporal split (prior → last order); implicit ALS vs. popularity baselines with P@K, R@K, NDCG@K and MAP@K.
5. **Scaling benchmarks** (`04_run_benchmarks.sh`): 1 / 2 / 4 workers, repeated runs in shuffled order, Spark event logs → per-stage shuffle and GC metrics (`04b_parse_eventlogs.py`).
6. **Single-node baseline** (`08_single_node_baseline.py`): what Pandas can and cannot do on the same data.
7. **Report data** (`05_plot_results.py`, `09_export_report_data.py`, `06_build_pptx.py`): figures, LaTeX macros/tables and the PowerPoint deck are generated from `outputs/`. No number is typed by hand.

The review that motivated the current methodology, with its findings and fixes, is in [docs/04_PROJE_REVIEW.md](docs/04_PROJE_REVIEW.md). Turkish onboarding docs are in [docs/](docs/).

---

## Project Structure

```text
.
├── Dockerfile                  # apache/spark:3.5.5-python3 + pandas (needed by toPandas())
├── docker-compose.yml          # 1 Master + scalable Workers, /data /scripts /outputs mounts
├── pyproject.toml / uv.lock    # Python dependencies (uv)
├── data/                       # NOT in git - see "Data"
│   ├── raw/instacart/*.csv
│   ├── raw/amazon/amazon_grocery_reviews.csv
│   ├── parquet/                # processed pipeline tables
│   └── parquet_raw/            # 1:1 Parquet copies used only by the format benchmark
├── scripts/
│   ├── 00_setup.sh             # uv sync + portable JDK 17 in .jdk (no root)
│   ├── 00_download_data.sh     # fetch / verify raw data
│   ├── cluster.sh              # start/stop/status of a local Standalone cluster
│   ├── run_spark.sh            # run a step against the active master
│   ├── common.py               # shared SparkSession, paths, timing helpers
│   ├── 01_etl_parquet.py
│   ├── 02_fpgrowth.py
│   ├── 03_als.py
│   ├── 04_benchmark_job.py / 04_run_benchmarks.sh / 04b_parse_eventlogs.py
│   ├── 05_plot_results.py      # figures + worker_benchmarks_with_speedup.csv
│   ├── 06_build_pptx.py        # PowerPoint deck from generated metrics
│   ├── 07_als_implicit_ranking.py
│   ├── 08_single_node_baseline.py
│   ├── 09_export_report_data.py # LaTeX macros/tables + metrics.json
│   └── bench_stats.py          # speedup / efficiency / Karp-Flatt aggregation
├── outputs/                    # metrics (CSV/JSON), figures/, eventlogs/
├── report/                     # IEEE report (.tex) + generated/ + figures/
├── presentation/               # Beamer (.tex), .pptx, generated/, figures/
└── docs/                       # Turkish onboarding docs and the project review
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

### Option A: local Spark Standalone cluster (no root / Docker needed)

```bash
./scripts/cluster.sh start 2 2 2g             # 2 workers x (2 cores, 2 GB); UI: http://127.0.0.1:8080

./scripts/run_spark.sh scripts/01_etl_parquet.py
./scripts/run_spark.sh scripts/02_fpgrowth.py
./scripts/run_spark.sh scripts/03_als.py
./scripts/run_spark.sh scripts/07_als_implicit_ranking.py
./scripts/cluster.sh stop

./scripts/04_run_benchmarks.sh                # REPEATS=3 by default; starts/stops its own clusters
.venv/bin/python scripts/08_single_node_baseline.py

.venv/bin/python scripts/05_plot_results.py   # figures
.venv/bin/python scripts/09_export_report_data.py   # report/presentation numbers + figure copies
.venv/bin/python scripts/06_build_pptx.py     # PowerPoint deck
```

Useful environment variables: `NUM_PARTITIONS` (default 16), `BENCH_REPEATS` (format benchmark, default 5), `REPEATS` (scaling benchmark, default 3), `MIN_ITEM_BUYERS` (default 50), `EVAL_USERS` (default 20000), `TOP_K` (default 10), `ALS_RANKS` (e.g. `16,32,64`), `ALS_ALPHA`, `ALS_REG`.

### Option B: Docker Compose

```bash
docker compose build
docker compose up -d --scale spark-worker=2

for step in 01_etl_parquet 02_fpgrowth 03_als 07_als_implicit_ranking; do
  docker exec -e SPARK_MASTER=spark://spark-master:7077 -e DATA_DIR=/data -e OUTPUT_DIR=/outputs \
    spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
    --driver-memory 3g /scripts/$step.py
done

docker compose down
```
Under `spark-submit` the driver JVM starts before the script runs. The driver memory must therefore be passed as `--driver-memory`; the value set in code is ignored. The scaling benchmark script (`04_run_benchmarks.sh`) drives the local Standalone cluster of Option A. For Docker, change `--scale spark-worker=1|2|4` and run `04_benchmark_job.py <workers> <rep>` manually.

### Compiling the report and slides

Both `.tex` files `\input` the generated macros and tables, so run `09_export_report_data.py` first. Values not produced yet render as a red **??**.

```bash
cd report && pdflatex yzv411_final_report.tex && pdflatex yzv411_final_report.tex
cd presentation && pdflatex yzv411_presentation.tex
```
For Overleaf, upload the whole `report/` (or `presentation/`) folder, **including `generated/` and `figures/`**.

---

## Results

All results are produced by the scripts above and collected in `report/generated/metrics.json` after step 9. The numbers in the original submission came from an earlier version of the pipeline. Several of them were measured in a way the review found misleading: read splits instead of hash partitions, CSV vs. Parquet on different tables, single benchmark runs, and RMSE without a baseline. See [docs/04_PROJE_REVIEW.md](docs/04_PROJE_REVIEW.md); they are superseded by the re-run.
