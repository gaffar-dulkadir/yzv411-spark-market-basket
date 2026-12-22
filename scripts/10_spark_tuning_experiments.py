"""
Step 10: Spark configuration experiments on the project's own data.

The lectures list the knobs that matter for DataFrame performance; this step
measures them on our workload instead of assuming defaults (each setting:
1 warm-up run + TUNING_REPEATS timed runs, median reported):

  A. spark.sql.shuffle.partitions in {cores, 2x cores, 4x cores, 200}
     x Adaptive Query Execution on / off               (Recitation 4 §11.1, Lecture 7 AQE)
     workloads: basket building (groupBy + collect_set) and the orders join
  B. joining the 50k-row product table: sort-merge join vs broadcast join
                                                        (Lecture 7, "broadcast small tables")
  C. toPandas() with Arrow off / on                     (Recitation 3 §4.2)
  D. re-using a DataFrame from disk vs from cache()     (Recitation 4, "why cache?")

Run on the same cluster as steps 1-3 (2 workers x 2 cores by default).
"""

import time

from pyspark.sql import functions as F

import settings as S
from common import finish, get_spark, plan_facts, require_inputs, save_plan, timed_repeats, write_json, write_rows_csv


def main():
    op_uri = S.data_uri("parquet", "instacart_order_products")
    orders_uri = S.data_uri("parquet", "instacart_orders")
    spark = get_spark("YZV411-10-Spark-Tuning")
    require_inputs(spark, [op_uri, orders_uri], "Run 01_etl_parquet.py first.")
    cores = spark.sparkContext.defaultParallelism
    reps = S.TUNING_REPEATS
    rows = []

    op = spark.read.parquet(op_uri)
    orders = spark.read.parquet(orders_uri)
    products = spark.read.parquet(S.data_uri("parquet", "instacart_products"))

    def record(experiment, setting, fn, **extra):
        r = timed_repeats(fn, reps)
        rows.append({"experiment": experiment, "setting": setting, **extra,
                     "median_sec": r["median_sec"], "stdev_sec": r["stdev_sec"], "repeats": reps})
        print(f"  {experiment:22s} {setting:28s} {r['median_sec']:.3f}s ± {r['stdev_sec']:.3f}")

    # ------------------------------------------------------------------
    # A. Shuffle partitions x AQE
    # ------------------------------------------------------------------
    print(f"A. shuffle partitions x AQE ({cores} cores)")
    workloads = {
        "basket_groupby": lambda: op.groupBy("order_id").agg(F.collect_set("product_id").alias("items"))
                                    .agg(F.sum(F.size("items"))).collect(),
        "orders_join": lambda: op.select("order_id", "product_id")
                                 .join(orders.select("order_id", "order_dow"), "order_id")
                                 .groupBy("order_dow").count().collect(),
    }
    for aqe in ["true", "false"]:
        spark.conf.set("spark.sql.adaptive.enabled", aqe)
        for parts in sorted({cores, 2 * cores, 4 * cores, 200}):
            spark.conf.set("spark.sql.shuffle.partitions", str(parts))
            for name, fn in workloads.items():
                record(name, f"partitions={parts} aqe={aqe}", fn, shuffle_partitions=parts, aqe=aqe)
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    spark.conf.set("spark.sql.shuffle.partitions", str(S.SHUFFLE_PARTITIONS))

    # ------------------------------------------------------------------
    # B. Sort-merge join vs broadcast join of the product table
    # ------------------------------------------------------------------
    print("B. sort-merge vs broadcast join")
    small = products.select("product_id", "aisle_id")
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")     # forbid automatic broadcasts
    smj = op.join(small, "product_id").groupBy("aisle_id").count()
    smj_plan = save_plan(smj, "10_sort_merge_join")
    record("product_join", "sort-merge (broadcast off)", lambda: smj.collect())
    bhj = op.join(F.broadcast(small), "product_id").groupBy("aisle_id").count()   # explicit hint still works
    bhj_plan = save_plan(bhj, "10_broadcast_join")
    record("product_join", "broadcast hint", lambda: bhj.collect())
    spark.conf.unset("spark.sql.autoBroadcastJoinThreshold")

    # ------------------------------------------------------------------
    # C. toPandas with and without Arrow
    # ------------------------------------------------------------------
    print("C. toPandas with Arrow off / on")
    sample = op.select("order_id", "product_id", "user_id", "reordered").limit(1_000_000).cache()
    n_sample = sample.count()
    for arrow in ["false", "true"]:
        spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", arrow)
        record("to_pandas", f"arrow={arrow}", lambda: sample.toPandas(), rows_transferred=n_sample)
    spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "true")
    sample.unpersist()

    # ------------------------------------------------------------------
    # D. Reading the same data from Parquet vs from the cache
    # ------------------------------------------------------------------
    print("D. disk vs cache")
    query = lambda df: df.groupBy("eval_set").agg(F.avg("add_to_cart_order")).collect()  # noqa: E731
    record("reuse", "read Parquet every time", lambda: query(spark.read.parquet(op_uri)))
    cached = spark.read.parquet(op_uri).cache()
    t0 = time.perf_counter()
    cached.count()
    fill_sec = time.perf_counter() - t0
    record("reuse", "cached in memory", lambda: query(cached), cache_fill_sec=round(fill_sec, 3))
    cached.unpersist()

    write_rows_csv("spark_tuning.csv", rows, ["experiment", "setting", "shuffle_partitions", "aqe",
                                              "median_sec", "stdev_sec", "repeats", "rows_transferred",
                                              "cache_fill_sec"])

    def best(name):
        cands = [r for r in rows if r["experiment"] == name]
        return min(cands, key=lambda r: r["median_sec"]) if cands else None

    def med(experiment, setting):
        return next((r["median_sec"] for r in rows if r["experiment"] == experiment and r["setting"] == setting), None)

    write_json("spark_tuning.json", {
        "cores": cores, "repeats": reps,
        "best_basket_groupby": best("basket_groupby"),
        "best_orders_join": best("orders_join"),
        "default_200_aqe_on_basket_sec": med("basket_groupby", "partitions=200 aqe=true"),
        "default_200_aqe_off_basket_sec": med("basket_groupby", "partitions=200 aqe=false"),
        "sort_merge_join_sec": med("product_join", "sort-merge (broadcast off)"),
        "broadcast_join_sec": med("product_join", "broadcast hint"),
        "to_pandas_arrow_off_sec": med("to_pandas", "arrow=false"),
        "to_pandas_arrow_on_sec": med("to_pandas", "arrow=true"),
        "to_pandas_rows": n_sample,
        "disk_read_sec": med("reuse", "read Parquet every time"),
        "cached_read_sec": med("reuse", "cached in memory"),
        "plans": {"sort_merge": plan_facts(smj_plan), "broadcast": plan_facts(bhj_plan)},
    })
    finish(spark)


if __name__ == "__main__":
    main()
