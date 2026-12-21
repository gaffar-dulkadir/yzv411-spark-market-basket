# Large Scale Market Basket and Product Recommendation System with Apache Spark

**Course:** YZV411E – Big Data Analytics  
**Team:** Azizagha Majidov (150230910), Gaffar Dulkadir (150210306), Hüseyin Korkut (150210314)

## Overview
An end-to-end distributed data analytics pipeline built with **Apache Spark (PySpark)** and **Spark MLlib** on more than **1.43 GB** of raw e-commerce data (**Instacart Market Basket Analysis** + **Amazon Grocery & Gourmet Food Reviews**):

1. **ETL, Parquet & Partitioning (`scripts/01_etl_parquet.py`):** Cleans nulls/types, converts raw CSVs to Snappy-compressed Apache Parquet, unifies Instacart + Amazon interactions into `(user_id, item_id, interaction)` with `UNION`, hash-partitions with `repartition("user_id")`, verifies partition load balance, and benchmarks CSV vs. Parquet.
2. **Market Basket Analysis (`scripts/02_fpgrowth.py`):** Runs Spark MLlib **FP-Growth** across 3.35M Instacart shopping baskets with multiple `(minSupport, minConfidence)` thresholds and extracts top association rules (support, confidence, lift).
3. **Collaborative Filtering (`scripts/03_als.py`):** Trains Spark MLlib **ALS** on 27.94M unified user-item interactions (80% train / 20% test), evaluates **RMSE** and **MAE**, and generates top-5 product recommendations for sample users.
4. **Distributed Speed-up Benchmarks (`scripts/04_run_benchmarks.sh`):** Measures pipeline runtime across **1, 2, and 4 Spark workers** (2 cores & 2 GB RAM per worker) and plots speed-up curves (`scripts/05_plot_results.py`).

---

## Project Structure

```text
.
├── docker-compose.yml          # Multi-node Spark cluster (1 Master + scalable Workers, /data mount)
├── pyproject.toml              # Python dependencies managed by uv
├── data/
│   ├── raw/
│   │   ├── instacart/          # 680.3 MB raw Instacart CSVs
│   │   └── amazon/             # 778.9 MB raw Amazon Grocery Reviews CSV
│   └── parquet/                # 330.7 MB cleaned & hash-partitioned Parquet tables
├── scripts/
│   ├── cluster.sh              # Start/stop local Spark Standalone cluster (1/2/4 workers)
│   ├── run_spark.sh            # Runs a PySpark script against the active Spark Master
│   ├── 01_etl_parquet.py       # Cleaning, Parquet conversion, skew check, CSV vs Parquet test
│   ├── 02_fpgrowth.py          # FP-Growth hyperparameter sweep & association rules
│   ├── 03_als.py               # ALS training, RMSE evaluation & top-5 recommendations
│   ├── 04_benchmark_job.py     # Benchmark workload (FP-Growth + ALS)
│   ├── 04_run_benchmarks.sh    # Automates 1 vs 2 vs 4 worker runs
│   ├── 05_plot_results.py      # Generates report/presentation PNG plots
│   └── 06_build_pptx.py        # Builds 16:9 PowerPoint presentation (.pptx)
├── outputs/                    # Saved CSV/JSON metrics and PNG/JPG figures
├── report/
│   ├── yzv411_final_report.tex # IEEE two-column final report (Overleaf-ready)
│   └── figures/                # Plots + Spark UI screenshot for standalone LaTeX build
└── presentation/
    ├── yzv411_presentation.pptx # Ready-to-present 16:9 PowerPoint deck
    ├── yzv411_presentation.tex  # Beamer LaTeX slides (Overleaf-ready)
    └── figures/                 # Copied figures for standalone Beamer build
```

---

## Key Results Summary

| Metric | Result |
| :--- | :--- |
| Raw CSV Total Size | **1,459.2 MB** (Instacart: 680.3 MB + Amazon: 778.9 MB) |
| Apache Parquet Size | **330.7 MB** (**4.41×** compression) |
| Analytical Scan (CSV vs. Parquet) | `9.76 s` → `0.60 s` (**16.17× faster**) |
| Partition Balance (`repartition("user_id")`) | Max/Min ratio = **1.004** (balanced, no skew) |
| Instacart Shopping Baskets | **3,346,083** baskets (33.82M order-product rows) |
| Top Association Rule (by Lift) | `Organic Cilantro → Limes` (lift **5.80**, conf **0.254**) |
| Unified ALS Dataset (`UNION`) | **27,944,915** interactions (13.86M Instacart + 14.08M Amazon) |
| ALS Test RMSE (80/20 split) | **1.2386** overall (**0.6562** Instacart, **1.7828** Amazon) |
| Distributed Benchmark (1 → 2 → 4 workers) | Total: `198.7s → 134.6s → 142.1s` (**1.48×** peak); ALS: `111.0s → 74.6s → 66.7s` (**1.66×**) |

---

## How to Run

### Option A: Local `uv` + Spark Standalone Cluster (No Root / Docker Group Needed)
All binaries (`.venv` via `uv` and portable OpenJDK 17 in `.jdk`) live inside this directory:

```bash
# 1. Start a 2-worker Spark cluster (Spark Master Web UI: http://127.0.0.1:8080)
./scripts/cluster.sh start 2 2 2g
./scripts/cluster.sh status

# 2. Run pipeline steps
./scripts/run_spark.sh scripts/01_etl_parquet.py
./scripts/run_spark.sh scripts/02_fpgrowth.py
./scripts/run_spark.sh scripts/03_als.py

# 3. Stop cluster
./scripts/cluster.sh stop

# 4. Run 1 vs 2 vs 4 worker speed-up benchmarks & generate plots
./scripts/04_run_benchmarks.sh
.venv/bin/python scripts/05_plot_results.py
```

### Option B: Docker Compose Cluster
If your user has Docker daemon permissions (`docker` group):

```bash
# Start 1 Master + 2 Workers (change --scale spark-worker=1|2|4 for speed tests)
docker compose up -d --scale spark-worker=2

# Run scripts inside spark-master container (uses /data bind mount)
docker exec -e SPARK_MASTER=spark://spark-master:7077 -e DATA_DIR=/data -e OUTPUT_DIR=/outputs \
  spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /scripts/01_etl_parquet.py

# Stop containers
docker compose down
```

### Compiling the Final Report (LaTeX)
Upload the `report/` folder (`yzv411_final_report.tex` and `figures/`) directly to **Overleaf**, or compile locally with `pdflatex`:

```bash
cd report && pdflatex yzv411_final_report.tex && pdflatex yzv411_final_report.tex
```
