"""
Step 4: Distributed Performance Benchmark Workload (1 vs 2 vs 4 Workers).

Runs a fixed end-to-end MLlib workload (Parquet basket prep + FP-Growth +
ALS training & RMSE) and appends one row per run to outputs/worker_benchmarks.csv.

Usage: 04_benchmark_job.py <num_workers> [repetition] [run_order]

Review finding Ö4: runs are repeated in shuffled order by 04_run_benchmarks.sh;
each stage runs in its own Spark job group ("fpgrowth" / "als") so that
04b_parse_eventlogs.py can attribute shuffle bytes, GC time and spills to it.
Review finding m10: the Spark Master UI snapshot is taken WHILE this
application is running, so it actually shows the allocated cores.
"""

import csv
import json
import os
import sys
import time
import urllib.request
from urllib.parse import urlparse

from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.fpm import FPGrowth
from pyspark.ml.recommendation import ALS
from pyspark.sql import functions as F

from common import get_paths, get_spark, spark_master

CSV_COLUMNS = ["workers", "total_cores", "rep", "run_order", "app_id",
               "fpgrowth_sec", "als_sec", "total_sec", "rmse", "rules_count"]


def snapshot_master_ui(path):
    host = urlparse(spark_master()).hostname or "127.0.0.1"
    try:
        with urllib.request.urlopen(f"http://{host}:8080/json/", timeout=5) as resp:
            payload = json.load(resp)
        with open(path, "w") as f:
            json.dump(payload, f, indent=2)
    except Exception as exc:  # the benchmark itself must not fail because of the UI
        print(f"  (could not snapshot Spark Master UI: {exc})")


def main():
    num_workers = int(sys.argv[1]) if len(sys.argv) > 1 else 2
    rep = int(sys.argv[2]) if len(sys.argv) > 2 else 1
    run_order = int(sys.argv[3]) if len(sys.argv) > 3 else 1
    cores_per_worker = int(os.environ.get("CORES_PER_WORKER", "2"))
    total_cores = num_workers * cores_per_worker

    _, data_dir, output_dir = get_paths()
    parquet_dir = data_dir / "parquet"

    spark = get_spark(f"YZV411-Benchmark-{num_workers}workers-rep{rep}")
    sc = spark.sparkContext
    app_id = sc.applicationId

    print("=" * 65)
    print(f"Benchmark: {num_workers} worker(s), {total_cores} cores | rep {rep} | run #{run_order} | {app_id}")
    print("=" * 65)

    if rep == 1:
        snapshot_master_ui(output_dir / f"spark_ui_{num_workers}workers.json")

    t_total_start = time.perf_counter()

    # Stage 1: basket preparation + FP-Growth on all Instacart baskets
    sc.setJobGroup("fpgrowth", "Basket preparation + FP-Growth")
    t0 = time.perf_counter()
    order_products = spark.read.parquet(str(parquet_dir / "instacart_order_products"))
    baskets = order_products.groupBy("order_id").agg(F.collect_set("product_id").alias("items"))
    fp_model = FPGrowth(itemsCol="items", minSupport=0.010, minConfidence=0.20).fit(baskets)
    rules_cnt = fp_model.associationRules.count()
    fpgrowth_sec = time.perf_counter() - t0
    print(f"  [1/2] FP-Growth finished in {fpgrowth_sec:.2f}s (rules={rules_cnt:,})")

    # Stage 2: ALS training + test RMSE on the unified dataset
    sc.setJobGroup("als", "ALS training + RMSE")
    t0 = time.perf_counter()
    interactions = spark.read.parquet(str(parquet_dir / "unified_interactions"))
    train_df, test_df = interactions.randomSplit([0.8, 0.2], seed=42)
    als = ALS(
        userCol="user_id", itemCol="item_id", ratingCol="interaction",
        rank=10, maxIter=5, regParam=0.1, numUserBlocks=16, numItemBlocks=16,
        coldStartStrategy="drop", nonnegative=True, seed=42,
    )
    als_model = als.fit(train_df)
    rmse = RegressionEvaluator(metricName="rmse", labelCol="interaction",
                               predictionCol="prediction").evaluate(als_model.transform(test_df))
    als_sec = time.perf_counter() - t0
    print(f"  [2/2] ALS finished in {als_sec:.2f}s (RMSE={rmse:.4f})")

    total_sec = time.perf_counter() - t_total_start
    print(f"  ==> Total: {total_sec:.2f}s")

    bench_file = output_dir / "worker_benchmarks.csv"
    write_header = not bench_file.exists()
    with open(bench_file, "a", newline="") as f:
        writer = csv.writer(f)
        if write_header:
            writer.writerow(CSV_COLUMNS)
        writer.writerow([num_workers, total_cores, rep, run_order, app_id,
                         round(fpgrowth_sec, 3), round(als_sec, 3), round(total_sec, 3),
                         round(rmse, 4), rules_cnt])

    spark.stop()


if __name__ == "__main__":
    main()
