"""
Step 4: Distributed Performance Benchmark Workload (1 vs 2 vs 4 Workers).

Runs a consistent end-to-end Spark MLlib workload (Parquet basket prep +
FP-Growth + ALS training & RMSE evaluation) and appends timings to
outputs/worker_benchmarks.csv.
"""

import csv
import os
import sys
import time
from pathlib import Path

from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.fpm import FPGrowth
from pyspark.ml.recommendation import ALS
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main():
    num_workers = int(sys.argv[1]) if len(sys.argv) > 1 else 2
    cores_per_worker = int(os.environ.get("CORES_PER_WORKER", "2"))
    total_cores = num_workers * cores_per_worker

    base_dir = Path(os.environ.get("PROJECT_DIR", Path(__file__).resolve().parent.parent))
    data_dir = Path(os.environ.get("DATA_DIR", base_dir / "data"))
    output_dir = Path(os.environ.get("OUTPUT_DIR", base_dir / "outputs"))
    spark_master = os.environ.get("SPARK_MASTER", "spark://127.0.0.1:7077")

    output_dir.mkdir(parents=True, exist_ok=True)
    parquet_dir = data_dir / "parquet"

    spark = (
        SparkSession.builder
        .appName(f"YZV411-Benchmark-{num_workers}workers")
        .master(spark_master)
        .config("spark.sql.shuffle.partitions", "32")
        .config("spark.driver.memory", "3g")
        .config("spark.executor.memory", "1800m")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    print("=" * 65)
    print(f"Benchmark Run: {num_workers} worker(s) ({total_cores} total cores)")
    print("=" * 65)

    t_total_start = time.perf_counter()

    # Stage 1: Basket Preparation + FP-Growth on full Instacart data
    t0 = time.perf_counter()
    order_products = spark.read.parquet(str(parquet_dir / "instacart_order_products"))
    baskets = order_products.groupBy("order_id").agg(F.collect_set("product_id").alias("items"))
    fp = FPGrowth(itemsCol="items", minSupport=0.010, minConfidence=0.20)
    fp_model = fp.fit(baskets)
    rules_cnt = fp_model.associationRules.count()
    fpgrowth_sec = time.perf_counter() - t0
    print(f"  [1/2] FP-Growth finished in {fpgrowth_sec:.2f}s (rules={rules_cnt:,})")

    # Stage 2: ALS Training + Test RMSE on full Unified dataset (Instacart + Amazon)
    t0 = time.perf_counter()
    interactions = spark.read.parquet(str(parquet_dir / "unified_interactions"))
    train_df, test_df = interactions.randomSplit([0.8, 0.2], seed=42)
    als = ALS(
        userCol="user_id",
        itemCol="item_id",
        ratingCol="interaction",
        rank=10,
        maxIter=5,
        regParam=0.1,
        numUserBlocks=16,
        numItemBlocks=16,
        coldStartStrategy="drop",
        nonnegative=True,
        seed=42,
    )
    als_model = als.fit(train_df)
    preds = als_model.transform(test_df)
    rmse = RegressionEvaluator(metricName="rmse", labelCol="interaction", predictionCol="prediction").evaluate(preds)
    als_sec = time.perf_counter() - t0
    print(f"  [2/2] ALS finished in {als_sec:.2f}s (RMSE={rmse:.4f})")

    total_sec = time.perf_counter() - t_total_start
    print(f"  ==> Total Pipeline Time ({num_workers} workers): {total_sec:.2f}s")

    bench_file = output_dir / "worker_benchmarks.csv"
    write_header = not bench_file.exists()
    with open(bench_file, "a", newline="") as f:
        writer = csv.writer(f)
        if write_header:
            writer.writerow(["workers", "total_cores", "fpgrowth_sec", "als_sec", "total_sec", "rmse", "rules_count"])
        writer.writerow([
            num_workers,
            total_cores,
            round(fpgrowth_sec, 3),
            round(als_sec, 3),
            round(total_sec, 3),
            round(rmse, 4),
            rules_cnt,
        ])

    spark.stop()


if __name__ == "__main__":
    main()
