"""
Step 4: the fixed benchmark workload, run once per (workers, repetition).

Usage: 04_benchmark_job.py <num_workers> [repetition] [run_order]

The workload is a lighter version of steps 2 and 3 (FP-Growth at minSupport
0.010 and ALS with 5 iterations) so that one run takes minutes. Each stage runs
in its own Spark job group ("fpgrowth" / "als"); 04b_parse_eventlogs.py uses
the groups to attribute shuffle bytes, GC time and spills to a stage.

Two environments write to the same CSV, told apart by the 'env' column:
  * standalone - scripts/04_run_benchmarks.sh: N worker processes on ONE machine
  * dataproc   - scripts/dataproc/run_benchmarks.sh: N executors, one per worker VM
"""

import csv
import json
import sys
import time
import urllib.request
from urllib.parse import urlparse

from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.fpm import FPGrowth
from pyspark.ml.recommendation import ALS
from pyspark.sql import functions as F

import settings as S
from common import finish, get_spark, output_path, require_inputs

CSV_COLUMNS = ["env", "workers", "total_cores", "rep", "run_order", "app_id",
               "fpgrowth_sec", "als_sec", "total_sec", "rmse", "rules_count"]


def snapshot_master_ui(path):
    """Save the Standalone Master's JSON status while this application is running."""
    host = urlparse(S.SPARK_MASTER).hostname or "127.0.0.1"
    try:
        with urllib.request.urlopen(f"http://{host}:8080/json/", timeout=5) as resp:
            payload = json.load(resp)
        with open(path, "w") as f:
            json.dump(payload, f, indent=2)
    except Exception as exc:  # the benchmark must not fail because of the UI
        print(f"  (could not snapshot the Spark Master UI: {exc})")


def main():
    num_workers = int(sys.argv[1]) if len(sys.argv) > 1 else 2
    rep = int(sys.argv[2]) if len(sys.argv) > 2 else 1
    run_order = int(sys.argv[3]) if len(sys.argv) > 3 else 1
    env = S.env_str("BENCH_ENV", "dataproc" if S.RUN_MODE == "dataproc" else "standalone")
    cores_per_worker = S.env_int("CORES_PER_WORKER", 2)
    op_uri = S.data_uri("parquet", "instacart_order_products")
    unified_uri = S.data_uri("parquet", "unified_interactions")

    spark = get_spark(f"YZV411-Benchmark-{env}-{num_workers}workers-rep{rep}")
    require_inputs(spark, [op_uri, unified_uri], "Run 01_etl_parquet.py first.")
    sc = spark.sparkContext
    app_id = sc.applicationId
    if S.RUN_MODE == "local":   # local[*]: one process, every core of the machine
        cores_per_worker = sc.defaultParallelism // max(num_workers, 1)
    print(f"Benchmark [{env}]: {num_workers} worker(s), {num_workers * cores_per_worker} cores | "
          f"rep {rep} | run #{run_order} | {app_id}")

    if rep == 1 and env == "standalone":
        snapshot_master_ui(output_path(f"spark_ui_{num_workers}workers.json"))

    t_total = time.perf_counter()

    sc.setJobGroup("fpgrowth", "Basket preparation + FP-Growth")
    t0 = time.perf_counter()
    baskets = spark.read.parquet(op_uri).groupBy("order_id").agg(F.collect_set("product_id").alias("items"))
    fp_model = FPGrowth(itemsCol="items", minSupport=S.BENCH_FP_MIN_SUPPORT, minConfidence=0.20).fit(baskets)
    rules_cnt = fp_model.associationRules.count()
    fpgrowth_sec = time.perf_counter() - t0
    print(f"  [1/2] FP-Growth {fpgrowth_sec:.2f}s (rules={rules_cnt:,})")

    sc.setJobGroup("als", "ALS training + RMSE")
    t0 = time.perf_counter()
    train_df, test_df = spark.read.parquet(unified_uri).randomSplit([0.8, 0.2], seed=S.SEED)
    als_model = ALS(userCol="user_id", itemCol="item_id", ratingCol="interaction",
                    rank=S.ALS_RANK, maxIter=S.BENCH_ALS_MAX_ITER, regParam=S.ALS_REG,
                    numUserBlocks=S.ALS_BLOCKS, numItemBlocks=S.ALS_BLOCKS,
                    coldStartStrategy="drop", nonnegative=True, seed=S.SEED).fit(train_df)
    rmse = RegressionEvaluator(metricName="rmse", labelCol="interaction",
                               predictionCol="prediction").evaluate(als_model.transform(test_df))
    als_sec = time.perf_counter() - t0
    print(f"  [2/2] ALS {als_sec:.2f}s (RMSE={rmse:.4f})")

    total_sec = time.perf_counter() - t_total
    print(f"  ==> total {total_sec:.2f}s")

    # Standalone runs keep the original file name; Dataproc runs get their own file
    bench_file = output_path("worker_benchmarks.csv" if env == "standalone" else f"worker_benchmarks_{env}.csv")
    write_header = not bench_file.exists()
    with open(bench_file, "a", newline="") as f:
        writer = csv.writer(f)
        if write_header:
            writer.writerow(CSV_COLUMNS)
        writer.writerow([env, num_workers, num_workers * cores_per_worker, rep, run_order, app_id,
                         round(fpgrowth_sec, 3), round(als_sec, 3), round(total_sec, 3), round(rmse, 4), rules_cnt])

    finish(spark)


if __name__ == "__main__":
    main()
