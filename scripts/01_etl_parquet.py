"""
Step 1: read the raw CSVs with declared schemas, clean them, write Parquet and
build the unified (user_id, item_id, interaction, source) table for ALS.

It also measures what the report says about data layout:
  * data quality: rows read, rows whose key fields could not be parsed, rows dropped
  * schema inference vs. a declared schema (cost of inferSchema=True)
  * hash-partition balance of repartition(N, "user_id"), counted BEFORE writing
    (Spark re-splits files by bytes when it reads them back, so counting after
    reading would only measure Spark's read splits)
  * key skew: how much of the data the heaviest users carry
  * a like-for-like CSV vs Parquet benchmark: each raw CSV converted 1:1 and the
    same query timed on both, with a warm-up run and repeated measurements

Instacart tables are written with partitionBy("eval_set") and the unified table
with partitionBy("source"), so later filters on these columns skip whole folders.
"""

import math
import time

from pyspark import StorageLevel
from pyspark.sql import functions as F

import settings as S
from common import (finish, fs_size_mib, get_spark, max_min_ratio, output_path, plan_facts, require_inputs,
                    save_plan, timed_repeats, write_json)

# Declared schemas (DDL strings): no extra pass over the data to guess types,
# and the types are exactly what we expect (Lecture 7, "Schemas: inferred or declared?")
SCHEMAS = {
    "orders": "order_id INT, user_id INT, eval_set STRING, order_number INT, order_dow INT, "
              "order_hour_of_day INT, days_since_prior_order DOUBLE",
    "order_products": "order_id INT, product_id INT, add_to_cart_order INT, reordered INT",
    "products": "product_id INT, product_name STRING, aisle_id INT, department_id INT",
    "aisles": "aisle_id INT, aisle STRING",
    "departments": "department_id INT, department STRING",
}
# Amazon column names differ between dataset releases, so they are looked up by name
AMAZON_CANDIDATES = {"user": ["user_id", "reviewerID"], "item": ["parent_asin", "asin"], "rating": ["rating", "overall"]}


def resolve_column(columns, candidates, what):
    for c in candidates:
        if c in columns:
            return c
    raise ValueError(f"Could not find the {what} column; expected one of {candidates}, got {columns}")


def exact_index(df, col, offset, out_col):
    """
    Map distinct string IDs to dense, collision-free integer IDs.

    zipWithIndex is used on purpose: numbering rows with a window function
    (row_number over orderBy) without partitionBy would move all rows into a
    single partition. A hash such as xxhash64 % 50M would be cheaper but maps
    millions of IDs into a fixed number of buckets, so some distinct users
    would share an ID (birthday paradox).
    """
    mapping_rdd = (
        df.select(col).distinct().rdd
        .zipWithIndex()
        .map(lambda pair: (pair[0][0], int(pair[1]) + offset))
    )
    return mapping_rdd.toDF([col, out_col]).withColumn(out_col, F.col(out_col).cast("int"))


def partition_counts(df):
    rows = (df.withColumn("partition_id", F.spark_partition_id())
            .groupBy("partition_id").count().orderBy("partition_id").collect())
    return [(r["partition_id"], r["count"]) for r in rows]


def user_sample(df, fraction):
    """Deterministic sample of whole users: a user's orders all stay or all go."""
    if fraction >= 1.0:
        return df
    return df.filter(F.pmod(F.xxhash64("user_id", F.lit(S.SEED)), F.lit(10_000)) < int(fraction * 10_000))


def main():
    raw_instacart = S.data_uri("raw", "instacart")
    raw_amazon_csv = S.data_uri("raw", "amazon", "amazon_grocery_reviews.csv")
    parquet = lambda name: S.data_uri("parquet", name)          # noqa: E731  processed tables
    parquet_raw = lambda name: S.data_uri("parquet_raw", name)  # noqa: E731  1:1 copies for the benchmark
    ic = lambda name: f"{raw_instacart}/{name}"                  # noqa: E731

    spark = get_spark("YZV411-01-ETL-Parquet", shuffle_partitions=S.NUM_PARTITIONS)
    require_inputs(spark, [ic(f) for f in ["orders.csv", "order_products__prior.csv", "order_products__train.csv",
                                           "products.csv", "aisles.csv", "departments.csv"]] + [raw_amazon_csv],
                   "Download the data first: ./scripts/00_download_data.sh (see README).")

    def read_csv(path, schema):
        # enforceSchema=False: Spark checks the header names against the declared schema
        return spark.read.csv(path, header=True, schema=schema, mode=S.CSV_MODE, enforceSchema=False)

    quality = {}

    def clean(name, df, key_cols):
        """Drop rows whose key fields are null (missing or unparsable) and record how many."""
        any_null = F.expr(" OR ".join(f"{c} IS NULL" for c in key_cols))
        row = df.agg(F.count("*").alias("n"), F.sum(any_null.cast("int")).alias("bad")).first()  # one pass
        read_rows, null_keys = row["n"], row["bad"] or 0
        quality[name] = {"rows_read": read_rows, "rows_with_null_key": null_keys,
                         "rows_kept": read_rows - null_keys, "key_columns": key_cols}
        return df.dropna(subset=key_cols)

    # ------------------------------------------------------------------
    # Cost of schema inference on one table (Recitation 4 makes the same comparison)
    # ------------------------------------------------------------------
    spark.read.text(ic("orders.csv")).limit(1).collect()   # warm-up: the first job of a session pays JVM start-up costs
    t0 = time.perf_counter()
    spark.read.csv(ic("orders.csv"), header=True, inferSchema=True)   # inference reads the whole file now
    infer_sec = time.perf_counter() - t0
    t0 = time.perf_counter()
    read_csv(ic("orders.csv"), SCHEMAS["orders"])                      # declared: nothing is read yet
    declared_sec = time.perf_counter() - t0
    print(f"orders.csv: inferSchema {infer_sec:.2f}s vs declared schema {declared_sec:.3f}s")

    # ------------------------------------------------------------------
    # Instacart
    # ------------------------------------------------------------------
    print("1. Reading Instacart CSVs with declared schemas...")
    orders = clean("orders", user_sample(read_csv(ic("orders.csv"), SCHEMAS["orders"]), S.SAMPLE_FRACTION),
                   ["order_id", "user_id", "eval_set"])
    order_products = clean(
        "order_products",
        read_csv(ic("order_products__prior.csv"), SCHEMAS["order_products"])
        .unionByName(read_csv(ic("order_products__train.csv"), SCHEMAS["order_products"])),
        ["order_id", "product_id"])
    products = clean("products", read_csv(ic("products.csv"), SCHEMAS["products"]), ["product_id", "product_name"])
    aisles = clean("aisles", read_csv(ic("aisles.csv"), SCHEMAS["aisles"]), ["aisle_id"])
    departments = clean("departments", read_csv(ic("departments.csv"), SCHEMAS["departments"]), ["department_id"])

    # user_id, eval_set ('prior' = past orders, 'train' = each user's last order) and
    # order_number are attached to every order line: 02 and 07 rely on this temporal split.
    instacart_baskets = (
        order_products
        .join(orders.select("order_id", "user_id", "eval_set", "order_number"), on="order_id", how="inner")
        .repartition(S.NUM_PARTITIONS, "user_id")
    )
    etl_join_plan = save_plan(instacart_baskets, "01_orders_join")

    print("   Writing Instacart Parquet tables...")
    orders.repartition(S.NUM_PARTITIONS, "user_id").write.mode("overwrite").parquet(parquet("instacart_orders"))
    products.write.mode("overwrite").parquet(parquet("instacart_products"))
    aisles.write.mode("overwrite").parquet(parquet("instacart_aisles"))
    departments.write.mode("overwrite").parquet(parquet("instacart_departments"))
    # Low-cardinality partition column: a filter on eval_set reads only one folder
    instacart_baskets.write.mode("overwrite").partitionBy("eval_set").parquet(parquet("instacart_order_products"))
    baskets_pq = spark.read.parquet(parquet("instacart_order_products"))
    pruning_plan = save_plan(baskets_pq.filter(F.col("eval_set") == "train"), "01_eval_set_partition_filter")

    # ------------------------------------------------------------------
    # Amazon: name-based columns, collision-free IDs, de-duplicated pairs
    # ------------------------------------------------------------------
    print("2. Reading Amazon reviews...")
    header = spark.read.csv(raw_amazon_csv, header=True).columns   # only the header line is read
    u_col = resolve_column(header, AMAZON_CANDIDATES["user"], "Amazon user")
    i_col = resolve_column(header, AMAZON_CANDIDATES["item"], "Amazon item")
    r_col = resolve_column(header, AMAZON_CANDIDATES["rating"], "Amazon rating")
    amazon_types = {c: "STRING" for c in header}
    amazon_types[r_col] = "DOUBLE"
    for c in header:
        if c.lower() == "timestamp":
            amazon_types[c] = "BIGINT"
    amazon_schema = ", ".join(f"`{c}` {t}" for c, t in amazon_types.items())
    print(f"   Amazon columns: user={u_col}, item={i_col}, rating={r_col} (all: {header})")

    amazon_raw = read_csv(raw_amazon_csv, amazon_schema)
    if S.SAMPLE_FRACTION < 1.0:
        amazon_raw = amazon_raw.sample(fraction=S.SAMPLE_FRACTION, seed=S.SEED)
    amazon_clean = clean(
        "amazon_reviews",
        amazon_raw.select(F.col(u_col).alias("u_raw"), F.col(i_col).alias("i_raw"), F.col(r_col).alias("rating")),
        ["u_raw", "i_raw", "rating"],
    ).filter(F.col("rating").between(1.0, 5.0)).persist(StorageLevel.MEMORY_AND_DISK)
    amazon_rows_clean = amazon_clean.count()
    quality["amazon_reviews"]["rows_rating_out_of_range"] = quality["amazon_reviews"]["rows_kept"] - amazon_rows_clean

    # How many collisions would the old hash-based ID scheme have produced?
    legacy_hash = lambda c: F.abs(F.xxhash64(F.col(c))) % F.lit(50_000_000)  # noqa: E731
    id_stats = amazon_clean.agg(
        F.countDistinct("u_raw").alias("users"), F.countDistinct(legacy_hash("u_raw")).alias("users_hashed"),
        F.countDistinct("i_raw").alias("items"), F.countDistinct(legacy_hash("i_raw")).alias("items_hashed"),
    ).first()

    user_map = exact_index(amazon_clean, "u_raw", S.AMAZON_ID_OFFSET, "user_id")
    item_map = exact_index(amazon_clean, "i_raw", S.AMAZON_ID_OFFSET, "item_id")

    # The same user can rate the same parent item more than once (product variants):
    # average them so ALS sees one target per (user, item) cell.
    amazon_pairs = (
        amazon_clean.join(user_map, "u_raw").join(item_map, "i_raw")
        .groupBy("user_id", "item_id")
        .agg(F.avg("rating").alias("interaction"), F.count("*").alias("n_ratings"))
        .persist(StorageLevel.MEMORY_AND_DISK)
    )
    amazon_pairs_count = amazon_pairs.count()

    reviews_per_user = amazon_pairs.groupBy("user_id").count()
    q50, q90, q99 = reviews_per_user.approxQuantile("count", [0.5, 0.9, 0.99], 0.001)
    share_le2 = reviews_per_user.agg(F.avg((F.col("count") <= 2).cast("double"))).first()[0]

    amazon_interactions = amazon_pairs.select("user_id", "item_id", "interaction", F.lit("amazon").alias("source"))

    # ------------------------------------------------------------------
    # Instacart purchase counts -> 1..5 score
    # ------------------------------------------------------------------
    # reordered = 1 iff the user bought the product in an earlier order, so for a
    # (user, product) pair bought c times the reorder count is always c - 1 and
    # 1 + ln(1 + c + reorders) is exactly 1 + ln(2c). We use that form and check the identity.
    instacart_counts = (
        baskets_pq.groupBy("user_id", F.col("product_id").alias("item_id"))
        .agg(F.count("*").alias("purchase_count"), F.sum("reordered").alias("reorder_count"))
    )
    reorder_identity_violations = instacart_counts.filter(
        F.col("reorder_count") != F.col("purchase_count") - 1).count()
    instacart_interactions = instacart_counts.select(
        "user_id", "item_id",
        F.least(F.lit(5.0), F.lit(1.0) + F.log(F.lit(2.0) * F.col("purchase_count"))).alias("interaction"),
        F.lit("instacart").alias("source"),
    )

    # ------------------------------------------------------------------
    # UNION + hash partitioning, measured before writing
    # ------------------------------------------------------------------
    print("3. Building the unified table and measuring partition balance...")
    unified = (
        instacart_interactions.unionByName(amazon_interactions)
        .repartition(S.NUM_PARTITIONS, "user_id")
        .persist(StorageLevel.MEMORY_AND_DISK)
    )
    unified_rows = unified.count()
    hash_parts = partition_counts(unified)
    hash_counts = [c for _, c in hash_parts]
    with open(output_path("partition_distribution.csv"), "w") as f:
        f.write("partition_id,row_count\n")
        f.writelines(f"{pid},{cnt}\n" for pid, cnt in hash_parts)

    # Hashing balances keys, not rows: a few heavy users can still make one partition bigger
    rows_per_user = unified.groupBy("user_id").count().persist(StorageLevel.MEMORY_AND_DISK)
    n_users = rows_per_user.count()
    top_k = max(1, math.ceil(0.01 * n_users))
    top1pct_rows = rows_per_user.orderBy(F.desc("count")).limit(top_k).agg(F.sum("count")).first()[0]
    max_rows_user = rows_per_user.agg(F.max("count")).first()[0]
    rows_per_user.unpersist()

    unified.write.mode("overwrite").partitionBy("source").parquet(parquet("unified_interactions"))
    unified.unpersist()
    amazon_pairs.unpersist()
    amazon_clean.unpersist()

    unified_pq = spark.read.parquet(parquet("unified_interactions"))
    read_splits = partition_counts(unified_pq)   # Spark's byte-based read splits, kept for comparison
    with open(output_path("read_split_distribution.csv"), "w") as f:
        f.write("split_id,row_count\n")
        f.writelines(f"{pid},{cnt}\n" for pid, cnt in read_splits)

    stats_rows = unified_pq.groupBy("source").agg(
        F.count("*").alias("n"), F.avg("interaction").alias("mean"), F.stddev("interaction").alias("std")).collect()
    source_counts = {r["source"]: r["n"] for r in stats_rows}
    target_stats = {r["source"]: {"mean": round(r["mean"], 4), "std": round(r["std"] or 0.0, 4)} for r in stats_rows}

    # ------------------------------------------------------------------
    # Like-for-like CSV vs Parquet benchmark
    # ------------------------------------------------------------------
    print(f"4. Converting raw CSVs 1:1 to Parquet and timing both ({S.BENCH_REPEATS} repeats + warm-up)...")
    bench_tables = {
        "order_products__prior": (ic("order_products__prior.csv"), SCHEMAS["order_products"],
                                  lambda df: df.agg(F.sum("reordered")).collect()),
        "orders": (ic("orders.csv"), SCHEMAS["orders"],
                   lambda df: df.groupBy("eval_set").agg(F.avg("days_since_prior_order")).collect()),
        "amazon_reviews": (raw_amazon_csv, amazon_schema, lambda df: df.agg(F.avg(r_col)).collect()),
    }
    bench_rows = []
    fmt = dict.fromkeys(["csv_mib", "parquet_mib", "csv_count", "parquet_count", "csv_agg", "parquet_agg"], 0.0)
    for name, (csv_path, schema, query) in bench_tables.items():
        read_typed_csv = lambda p=csv_path, s=schema: read_csv(p, s)    # noqa: E731
        read_typed_csv().write.mode("overwrite").parquet(parquet_raw(name))
        read_pq = lambda p=parquet_raw(name): spark.read.parquet(p)   # noqa: E731

        csv_mib, pq_mib = fs_size_mib(spark, csv_path), fs_size_mib(spark, parquet_raw(name))
        res = {
            ("csv", "count"): timed_repeats(lambda: read_typed_csv().count(), S.BENCH_REPEATS),
            ("parquet", "count"): timed_repeats(lambda: read_pq().count(), S.BENCH_REPEATS),
            ("csv", "aggregate"): timed_repeats(lambda: query(read_typed_csv()), S.BENCH_REPEATS),
            ("parquet", "aggregate"): timed_repeats(lambda: query(read_pq()), S.BENCH_REPEATS),
        }
        for (form, q), r in res.items():
            bench_rows.append({"table": name, "format": form, "query": q,
                               "size_mib": round(csv_mib if form == "csv" else pq_mib, 2), **r})
        fmt["csv_mib"] += csv_mib
        fmt["parquet_mib"] += pq_mib
        for form in ("csv", "parquet"):
            fmt[f"{form}_count"] += res[(form, "count")]["median_sec"]
            fmt[f"{form}_agg"] += res[(form, "aggregate")]["median_sec"]
        print(f"   {name}: {csv_mib:.1f} MiB -> {pq_mib:.1f} MiB | aggregate "
              f"{res[('csv', 'aggregate')]['median_sec']:.2f}s -> {res[('parquet', 'aggregate')]['median_sec']:.2f}s")

    with open(output_path("csv_vs_parquet_benchmark.csv"), "w") as f:
        f.write("table,format,query,size_mib,median_sec,mean_sec,stdev_sec,min_sec,max_sec\n")
        for r in bench_rows:
            f.write(f"{r['table']},{r['format']},{r['query']},{r['size_mib']},{r['median_sec']},"
                    f"{r['mean_sec']},{r['stdev_sec']},{r['min_sec']},{r['max_sec']}\n")

    instacart_csv_mib = fs_size_mib(spark, raw_instacart)
    amazon_csv_mib = fs_size_mib(spark, raw_amazon_csv)
    processed_parquet_mib = fs_size_mib(spark, S.data_uri("parquet"))

    summary = {
        "size_unit": "MiB (1024^2 bytes)",
        "sample_fraction": S.SAMPLE_FRACTION,
        "run_mode": S.RUN_MODE,
        "csv_mode": S.CSV_MODE,
        # --- dataset ---
        "raw_csv_size_mib": round(instacart_csv_mib + amazon_csv_mib, 2),
        "instacart_csv_size_mib": round(instacart_csv_mib, 2),
        "amazon_csv_size_mib": round(amazon_csv_mib, 2),
        "instacart_orders": quality["orders"]["rows_kept"],
        "instacart_order_products_total": baskets_pq.count(),
        "instacart_unique_products": quality["products"]["rows_kept"],
        "amazon_reviews_rows": quality["amazon_reviews"]["rows_read"],
        "amazon_rows_after_cleaning": amazon_rows_clean,
        "amazon_distinct_users": id_stats["users"],
        "amazon_distinct_items": id_stats["items"],
        "amazon_legacy_hash_user_collisions": id_stats["users"] - id_stats["users_hashed"],
        "amazon_legacy_hash_item_collisions": id_stats["items"] - id_stats["items_hashed"],
        "amazon_duplicate_user_item_rows_merged": amazon_rows_clean - amazon_pairs_count,
        "amazon_reviews_per_user_p50": q50,
        "amazon_reviews_per_user_p90": q90,
        "amazon_reviews_per_user_p99": q99,
        "amazon_share_users_le2_reviews": round(share_le2, 4),
        "instacart_reorder_identity_violations": reorder_identity_violations,
        "unified_als_rows": unified_rows,
        "unified_instacart_rows": source_counts.get("instacart", 0),
        "unified_amazon_rows": source_counts.get("amazon", 0),
        "interaction_stats_by_source": target_stats,
        # --- data quality and schema ---
        "data_quality": quality,
        "schema_inference_sec": round(infer_sec, 3),
        "declared_schema_sec": round(declared_sec, 4),
        # --- partitioning ---
        "num_hash_partitions": len(hash_counts),
        "hash_partition_skew_max_min_ratio": round(max_min_ratio(hash_counts), 4),
        "num_read_splits": len(read_splits),
        "read_split_skew_max_min_ratio": round(max_min_ratio([c for _, c in read_splits]), 4),
        "unified_distinct_users": n_users,
        "max_rows_single_user": max_rows_user,
        "top1pct_users_row_share": round(top1pct_rows / unified_rows, 4),
        "plans": {"orders_join": plan_facts(etl_join_plan), "eval_set_filter": plan_facts(pruning_plan)},
        # --- like-for-like format benchmark ---
        "bench_repeats": S.BENCH_REPEATS,
        "format_csv_size_mib": round(fmt["csv_mib"], 2),
        "format_parquet_size_mib": round(fmt["parquet_mib"], 2),
        "format_compression_ratio": round(fmt["csv_mib"] / fmt["parquet_mib"], 2),
        "format_csv_count_median_sec": round(fmt["csv_count"], 3),
        "format_parquet_count_median_sec": round(fmt["parquet_count"], 3),
        "format_count_speedup_x": round(fmt["csv_count"] / fmt["parquet_count"], 2),
        "format_csv_agg_median_sec": round(fmt["csv_agg"], 3),
        "format_parquet_agg_median_sec": round(fmt["parquet_agg"], 3),
        "format_agg_speedup_x": round(fmt["csv_agg"] / fmt["parquet_agg"], 2),
        # --- pipeline footprint (also includes aggregation and dropped columns) ---
        "processed_parquet_size_mib": round(processed_parquet_mib, 2),
        "pipeline_size_reduction_x": round((instacart_csv_mib + amazon_csv_mib) / processed_parquet_mib, 2),
    }
    write_json("etl_summary.json", summary)

    print("\n=== ETL summary ===")
    for k, v in summary.items():
        print(f"  {k}: {v}")
    if reorder_identity_violations:
        print(f"WARNING: {reorder_identity_violations} pairs violate reorder_count == purchase_count - 1")

    finish(spark)


if __name__ == "__main__":
    main()
