"""
Step 1: Data Cleaning, Parquet Conversion, Hash Partitioning & CSV vs Parquet Benchmark.

Reads raw Instacart Market Basket CSVs and the Amazon Grocery Reviews CSV,
cleans nulls and data types, converts to Apache Parquet, builds the unified
(user_id, item_id, interaction, source) table for ALS, and measures:

  * hash-partition balance of repartition(N, "user_id") BEFORE writing
    (the old version measured Parquet read splits instead - review finding K1),
  * key-level skew (how much of the data the heaviest users carry),
  * a like-for-like CSV vs Parquet benchmark: every raw CSV converted 1:1
    (same rows, same columns, same types) and queried with repeated,
    warmed-up timings (review finding K2),
  * the pipeline-level storage footprint (raw CSV vs processed tables),
    reported separately because it also includes aggregation/column dropping.
"""

import math
import os

from pyspark import StorageLevel
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, LongType, StringType

from common import dir_size_mib, get_paths, get_spark, max_min_ratio, timed_repeats, write_json

AMAZON_ID_OFFSET = 10_000_000  # Instacart IDs are < 300k, so Amazon IDs never collide with them

# Typed schemas used for BOTH the CSV and the Parquet side of the format benchmark
INSTACART_TYPES = {
    "orders": {
        "order_id": IntegerType(), "user_id": IntegerType(), "eval_set": StringType(),
        "order_number": IntegerType(), "order_dow": IntegerType(),
        "order_hour_of_day": IntegerType(), "days_since_prior_order": DoubleType(),
    },
    "order_products__prior": {
        "order_id": IntegerType(), "product_id": IntegerType(),
        "add_to_cart_order": IntegerType(), "reordered": IntegerType(),
    },
}


def resolve_column(columns, candidates, what):
    """Pick a column by name instead of by position (review finding m1)."""
    for c in candidates:
        if c in columns:
            return c
    raise ValueError(f"Could not find the {what} column; expected one of {candidates}, got {columns}")


def cast_columns(df, types):
    return df.select([F.col(c).cast(t).alias(c) for c, t in types.items()])


def exact_index(df, col, offset, out_col):
    """
    Map distinct string IDs to dense, collision-free integer IDs.
    Replaces `abs(xxhash64(id)) % 50M`, which maps millions of IDs into 50M
    buckets and therefore merges some distinct users/items (birthday paradox,
    review finding Ö3).
    """
    mapping_rdd = (
        df.select(col).distinct().rdd
        .zipWithIndex()
        .map(lambda pair: (pair[0][0], int(pair[1]) + offset))
    )
    return mapping_rdd.toDF([col, out_col]).withColumn(out_col, F.col(out_col).cast(IntegerType()))


def partition_counts(df):
    rows = (
        df.withColumn("partition_id", F.spark_partition_id())
        .groupBy("partition_id").count().orderBy("partition_id").collect()
    )
    return [(r["partition_id"], r["count"]) for r in rows]


def main():
    base_dir, data_dir, output_dir = get_paths()
    num_partitions = int(os.environ.get("NUM_PARTITIONS", "16"))
    repeats = int(os.environ.get("BENCH_REPEATS", "5"))

    raw_instacart = data_dir / "raw" / "instacart"
    raw_amazon_csv = data_dir / "raw" / "amazon" / "amazon_grocery_reviews.csv"
    parquet_dir = data_dir / "parquet"            # processed tables used by the pipeline
    parquet_raw_dir = data_dir / "parquet_raw"    # 1:1 conversions used only for the format benchmark

    spark = get_spark("YZV411-ETL-Parquet-Partitioning", shuffle_partitions=num_partitions, executor_memory=None)

    print("=" * 65)
    print(f"1. Reading & cleaning raw CSV datasets (NUM_PARTITIONS={num_partitions})")
    print("=" * 65)

    def read_csv(path):
        return spark.read.csv(str(path), header=True, inferSchema=False)

    orders_raw = read_csv(raw_instacart / "orders.csv")
    prior_raw = read_csv(raw_instacart / "order_products__prior.csv")
    train_raw = read_csv(raw_instacart / "order_products__train.csv")
    products_raw = read_csv(raw_instacart / "products.csv")
    aisles_raw = read_csv(raw_instacart / "aisles.csv")
    departments_raw = read_csv(raw_instacart / "departments.csv")

    orders = cast_columns(orders_raw, INSTACART_TYPES["orders"]).dropna(subset=["order_id", "user_id"])
    order_products = (
        cast_columns(prior_raw.unionByName(train_raw), INSTACART_TYPES["order_products__prior"])
        .dropna(subset=["order_id", "product_id"])
    )
    products = (
        products_raw.select(
            F.col("product_id").cast(IntegerType()),
            F.col("product_name"),
            F.col("aisle_id").cast(IntegerType()),
            F.col("department_id").cast(IntegerType()),
        ).dropna(subset=["product_id", "product_name"])
    )
    # m8: cast the small lookup tables too
    aisles = aisles_raw.select(F.col("aisle_id").cast(IntegerType()), F.col("aisle")).dropna()
    departments = departments_raw.select(
        F.col("department_id").cast(IntegerType()), F.col("department")
    ).dropna()

    # Attach user_id AND eval_set: eval_set ('prior' vs 'train' = each user's last order)
    # enables temporal evaluation in 02_fpgrowth.py and 07_als_implicit_ranking.py (finding K3).
    instacart_baskets = (
        order_products
        .join(orders.select("order_id", "user_id", "eval_set"), on="order_id", how="inner")
        .repartition(num_partitions, "user_id")
    )

    print("Writing Instacart Parquet tables...")
    orders.repartition(num_partitions, "user_id").write.mode("overwrite").parquet(str(parquet_dir / "instacart_orders"))
    products.write.mode("overwrite").parquet(str(parquet_dir / "instacart_products"))
    aisles.write.mode("overwrite").parquet(str(parquet_dir / "instacart_aisles"))
    departments.write.mode("overwrite").parquet(str(parquet_dir / "instacart_departments"))
    instacart_baskets.write.mode("overwrite").parquet(str(parquet_dir / "instacart_order_products"))
    baskets_pq = spark.read.parquet(str(parquet_dir / "instacart_order_products"))

    # ------------------------------------------------------------------
    # Amazon: name-based columns, collision-free IDs, de-duplicated pairs
    # ------------------------------------------------------------------
    print("Processing Amazon Grocery Reviews CSV...")
    amazon_raw = read_csv(raw_amazon_csv)
    cols = amazon_raw.columns
    u_col = resolve_column(cols, ["user_id", "reviewerID"], "Amazon user")
    i_col = resolve_column(cols, ["parent_asin", "asin"], "Amazon item")
    r_col = resolve_column(cols, ["rating", "overall"], "Amazon rating")
    print(f"Amazon columns: user={u_col}, item={i_col}, rating={r_col} (all: {cols})")

    amazon_clean = (
        amazon_raw
        .select(F.col(u_col).alias("u_raw"), F.col(i_col).alias("i_raw"), F.col(r_col).cast(DoubleType()).alias("rating"))
        .dropna()
        .filter((F.col("rating") >= 1.0) & (F.col("rating") <= 5.0))
        .persist(StorageLevel.MEMORY_AND_DISK)
    )
    amazon_rows_clean = amazon_clean.count()

    # How many collisions would the previous hash-based scheme have produced?
    legacy_hash = lambda c: F.abs(F.xxhash64(F.col(c))) % F.lit(50_000_000)  # noqa: E731
    id_stats = amazon_clean.agg(
        F.countDistinct("u_raw").alias("users"),
        F.countDistinct(legacy_hash("u_raw")).alias("users_hashed"),
        F.countDistinct("i_raw").alias("items"),
        F.countDistinct(legacy_hash("i_raw")).alias("items_hashed"),
    ).first()

    user_map = exact_index(amazon_clean, "u_raw", AMAZON_ID_OFFSET, "user_id")
    item_map = exact_index(amazon_clean, "i_raw", AMAZON_ID_OFFSET, "item_id")

    amazon_pairs = (
        amazon_clean
        .join(user_map, "u_raw")
        .join(item_map, "i_raw")
        .groupBy("user_id", "item_id")
        .agg(F.avg("rating").alias("interaction"), F.count("*").alias("n_ratings"))
        .persist(StorageLevel.MEMORY_AND_DISK)
    )
    amazon_pairs_count = amazon_pairs.count()
    amazon_duplicate_rows = amazon_rows_clean - amazon_pairs_count

    # m7: measure (instead of assume) how sparse the Amazon side is
    reviews_per_user = amazon_pairs.groupBy("user_id").count()
    q50, q90, q99 = reviews_per_user.approxQuantile("count", [0.5, 0.9, 0.99], 0.001)
    share_le2 = reviews_per_user.agg(F.avg((F.col("count") <= 2).cast("double"))).first()[0]

    amazon_interactions = amazon_pairs.select(
        "user_id", "item_id", "interaction", F.lit("amazon").alias("source")
    )

    # ------------------------------------------------------------------
    # Instacart implicit -> 1..5 score
    # ------------------------------------------------------------------
    # 'reordered' = 1 iff the user bought the product in an earlier order, so for a
    # (user, product) pair bought c times, reorder_count == c - 1 and the former
    # formula 1 + ln(1 + c + r) is exactly 1 + ln(2c). We use the explicit form and
    # verify the identity instead of presenting reorders as extra signal (finding Ö2).
    instacart_counts = (
        baskets_pq
        .groupBy("user_id", F.col("product_id").alias("item_id"))
        .agg(F.count("*").alias("purchase_count"), F.sum("reordered").alias("reorder_count"))
    )
    reorder_identity_violations = instacart_counts.filter(
        F.col("reorder_count") != F.col("purchase_count") - 1
    ).count()

    instacart_interactions = instacart_counts.select(
        "user_id",
        "item_id",
        F.least(F.lit(5.0), F.lit(1.0) + F.log(F.lit(2.0) * F.col("purchase_count"))).cast(DoubleType()).alias("interaction"),
        F.lit("instacart").alias("source"),
    )

    # ------------------------------------------------------------------
    # UNION + hash partitioning, measured BEFORE writing (finding K1)
    # ------------------------------------------------------------------
    unified = (
        instacart_interactions
        .unionByName(amazon_interactions)
        .repartition(num_partitions, "user_id")
        .persist(StorageLevel.MEMORY_AND_DISK)
    )
    unified_rows = unified.count()

    print("Measuring hash-partition balance of repartition(N, 'user_id')...")
    hash_parts = partition_counts(unified)
    hash_counts = [c for _, c in hash_parts]
    with open(output_dir / "partition_distribution.csv", "w") as f:
        f.write("partition_id,row_count\n")
        for pid, cnt in hash_parts:
            f.write(f"{pid},{cnt}\n")

    # Key-level skew: hashing balances keys, not rows, so heavy users can still skew partitions
    rows_per_user = unified.groupBy("user_id").count().persist(StorageLevel.MEMORY_AND_DISK)
    n_users = rows_per_user.count()
    top_k = max(1, math.ceil(0.01 * n_users))
    top1pct_rows = rows_per_user.orderBy(F.desc("count")).limit(top_k).agg(F.sum("count")).first()[0]
    max_rows_user = rows_per_user.agg(F.max("count")).first()[0]
    rows_per_user.unpersist()

    unified.write.mode("overwrite").parquet(str(parquet_dir / "unified_interactions"))
    unified.unpersist()
    amazon_pairs.unpersist()
    amazon_clean.unpersist()

    unified_pq = spark.read.parquet(str(parquet_dir / "unified_interactions"))
    read_splits = partition_counts(unified_pq)   # kept for comparison: Spark's byte-based read splits
    with open(output_dir / "read_split_distribution.csv", "w") as f:
        f.write("split_id,row_count\n")
        for pid, cnt in read_splits:
            f.write(f"{pid},{cnt}\n")

    source_counts = {r["source"]: r["count"] for r in unified_pq.groupBy("source").count().collect()}
    target_stats = {
        r["source"]: {"mean": round(r["mean"], 4), "std": round(r["std"], 4)}
        for r in unified_pq.groupBy("source").agg(
            F.avg("interaction").alias("mean"), F.stddev("interaction").alias("std")
        ).collect()
    }

    # ------------------------------------------------------------------
    # Like-for-like CSV vs Parquet benchmark (finding K2)
    # ------------------------------------------------------------------
    print(f"Converting raw CSVs 1:1 to Parquet and benchmarking ({repeats} repeats + warm-up)...")
    amazon_types = {u_col: StringType(), i_col: StringType(), r_col: DoubleType()}
    ts_col = next((c for c in cols if c.lower() == "timestamp"), None)
    if ts_col:
        amazon_types[ts_col] = LongType()
    for c in cols:  # keep every remaining column as string: a 1:1 conversion drops nothing
        amazon_types.setdefault(c, StringType())

    bench_tables = {
        "order_products__prior": (raw_instacart / "order_products__prior.csv", INSTACART_TYPES["order_products__prior"],
                                  lambda df: df.agg(F.sum("reordered")).collect()),
        "orders": (raw_instacart / "orders.csv", INSTACART_TYPES["orders"],
                   lambda df: df.groupBy("eval_set").agg(F.avg("days_since_prior_order")).collect()),
        "amazon_reviews": (raw_amazon_csv, amazon_types,
                           lambda df: df.agg(F.avg(r_col)).collect()),
    }

    bench_rows = []
    fmt = {"csv_mib": 0.0, "parquet_mib": 0.0, "csv_count": 0.0, "parquet_count": 0.0,
           "csv_agg": 0.0, "parquet_agg": 0.0}
    for name, (csv_path, types, query) in bench_tables.items():
        typed_csv = lambda p=csv_path, t=types: cast_columns(read_csv(p), t)  # noqa: E731
        pq_path = parquet_raw_dir / name
        typed_csv().write.mode("overwrite").parquet(str(pq_path))
        read_pq = lambda p=pq_path: spark.read.parquet(str(p))  # noqa: E731

        csv_mib, pq_mib = dir_size_mib(csv_path), dir_size_mib(pq_path)
        res = {
            ("csv", "count"): timed_repeats(lambda: typed_csv().count(), repeats),
            ("parquet", "count"): timed_repeats(lambda: read_pq().count(), repeats),
            ("csv", "aggregate"): timed_repeats(lambda: query(typed_csv()), repeats),
            ("parquet", "aggregate"): timed_repeats(lambda: query(read_pq()), repeats),
        }
        for (form, q), r in res.items():
            bench_rows.append({"table": name, "format": form, "query": q,
                               "size_mib": round(csv_mib if form == "csv" else pq_mib, 2), **r})
        fmt["csv_mib"] += csv_mib
        fmt["parquet_mib"] += pq_mib
        fmt["csv_count"] += res[("csv", "count")]["median_sec"]
        fmt["parquet_count"] += res[("parquet", "count")]["median_sec"]
        fmt["csv_agg"] += res[("csv", "aggregate")]["median_sec"]
        fmt["parquet_agg"] += res[("parquet", "aggregate")]["median_sec"]
        print(f"  {name}: {csv_mib:.1f} MiB -> {pq_mib:.1f} MiB | agg "
              f"{res[('csv', 'aggregate')]['median_sec']:.2f}s -> {res[('parquet', 'aggregate')]['median_sec']:.2f}s")

    with open(output_dir / "csv_vs_parquet_benchmark.csv", "w") as f:
        f.write("table,format,query,size_mib,median_sec,mean_sec,stdev_sec,min_sec,max_sec\n")
        for r in bench_rows:
            f.write(f"{r['table']},{r['format']},{r['query']},{r['size_mib']},{r['median_sec']},"
                    f"{r['mean_sec']},{r['stdev_sec']},{r['min_sec']},{r['max_sec']}\n")

    instacart_csv_mib = dir_size_mib(raw_instacart)
    amazon_csv_mib = dir_size_mib(raw_amazon_csv)
    processed_parquet_mib = dir_size_mib(parquet_dir)

    summary = {
        "size_unit": "MiB (1024^2 bytes)",
        # --- dataset ---
        "raw_csv_size_mib": round(instacart_csv_mib + amazon_csv_mib, 2),
        "instacart_csv_size_mib": round(instacart_csv_mib, 2),
        "amazon_csv_size_mib": round(amazon_csv_mib, 2),
        "instacart_orders": orders.count(),
        "instacart_order_products_total": baskets_pq.count(),
        "instacart_unique_products": products.count(),
        "amazon_reviews_rows": amazon_raw.count(),
        "amazon_rows_after_cleaning": amazon_rows_clean,
        "amazon_distinct_users": id_stats["users"],
        "amazon_distinct_items": id_stats["items"],
        "amazon_legacy_hash_user_collisions": id_stats["users"] - id_stats["users_hashed"],
        "amazon_legacy_hash_item_collisions": id_stats["items"] - id_stats["items_hashed"],
        "amazon_duplicate_user_item_rows_merged": amazon_duplicate_rows,
        "amazon_reviews_per_user_p50": q50,
        "amazon_reviews_per_user_p90": q90,
        "amazon_reviews_per_user_p99": q99,
        "amazon_share_users_le2_reviews": round(share_le2, 4),
        "instacart_reorder_identity_violations": reorder_identity_violations,
        "unified_als_rows": unified_rows,
        "unified_instacart_rows": source_counts.get("instacart", 0),
        "unified_amazon_rows": source_counts.get("amazon", 0),
        "interaction_stats_by_source": target_stats,
        # --- partitioning (K1) ---
        "num_hash_partitions": len(hash_counts),
        "hash_partition_skew_max_min_ratio": round(max_min_ratio(hash_counts), 4),
        "num_read_splits": len(read_splits),
        "read_split_skew_max_min_ratio": round(max_min_ratio([c for _, c in read_splits]), 4),
        "unified_distinct_users": n_users,
        "max_rows_single_user": max_rows_user,
        "top1pct_users_row_share": round(top1pct_rows / unified_rows, 4),
        # --- like-for-like format benchmark (K2) ---
        "bench_repeats": repeats,
        "format_csv_size_mib": round(fmt["csv_mib"], 2),
        "format_parquet_size_mib": round(fmt["parquet_mib"], 2),
        "format_compression_ratio": round(fmt["csv_mib"] / fmt["parquet_mib"], 2),
        "format_csv_count_median_sec": round(fmt["csv_count"], 3),
        "format_parquet_count_median_sec": round(fmt["parquet_count"], 3),
        "format_count_speedup_x": round(fmt["csv_count"] / fmt["parquet_count"], 2),
        "format_csv_agg_median_sec": round(fmt["csv_agg"], 3),
        "format_parquet_agg_median_sec": round(fmt["parquet_agg"], 3),
        "format_agg_speedup_x": round(fmt["csv_agg"] / fmt["parquet_agg"], 2),
        # --- pipeline-level footprint (includes aggregation + dropped columns) ---
        "processed_parquet_size_mib": round(processed_parquet_mib, 2),
        "pipeline_size_reduction_x": round((instacart_csv_mib + amazon_csv_mib) / processed_parquet_mib, 2),
    }
    write_json(output_dir / "etl_summary.json", summary)

    print("\n=== ETL Summary ===")
    for k, v in summary.items():
        print(f"  {k}: {v}")
    if reorder_identity_violations:
        print(f"WARNING: {reorder_identity_violations} pairs violate reorder_count == purchase_count - 1")

    spark.stop()


if __name__ == "__main__":
    main()
