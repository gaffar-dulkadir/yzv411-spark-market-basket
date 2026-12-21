"""
Step 1: Data Cleaning, Parquet Conversion, Hash Partitioning & CSV vs Parquet Benchmark.

Reads raw Instacart Market Basket CSVs and Amazon Grocery Reviews CSV,
cleans nulls and data types, converts to Apache Parquet with repartition("user_id"),
checks partition balance (data skew), and compares CSV vs Parquet read time & size.
"""

import json
import os
import time
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType


def get_dir_size_mb(path: Path) -> float:
    if path.is_file():
        return path.stat().st_size / (1024 * 1024)
    total = sum(f.stat().st_size for f in path.rglob("*") if f.is_file())
    return total / (1024 * 1024)


def main():
    base_dir = Path(os.environ.get("PROJECT_DIR", Path(__file__).resolve().parent.parent))
    data_dir = Path(os.environ.get("DATA_DIR", base_dir / "data"))
    output_dir = Path(os.environ.get("OUTPUT_DIR", base_dir / "outputs"))
    spark_master = os.environ.get("SPARK_MASTER", "spark://127.0.0.1:7077")
    num_partitions = int(os.environ.get("NUM_PARTITIONS", "16"))

    output_dir.mkdir(parents=True, exist_ok=True)
    raw_instacart = data_dir / "raw" / "instacart"
    raw_amazon_csv = data_dir / "raw" / "amazon" / "amazon_grocery_reviews.csv"
    parquet_dir = data_dir / "parquet"

    spark = (
        SparkSession.builder
        .appName("YZV411-ETL-Parquet-Partitioning")
        .master(spark_master)
        .config("spark.sql.shuffle.partitions", str(num_partitions))
        .config("spark.driver.memory", "3g")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    print("=" * 65)
    print(f"Spark Master: {spark_master}")
    print("1. Reading & Cleaning Raw CSV Datasets")
    print("=" * 65)

    # --- Read Instacart CSVs ---
    orders_raw = spark.read.csv(str(raw_instacart / "orders.csv"), header=True, inferSchema=False)
    prior_raw = spark.read.csv(str(raw_instacart / "order_products__prior.csv"), header=True, inferSchema=False)
    train_raw = spark.read.csv(str(raw_instacart / "order_products__train.csv"), header=True, inferSchema=False)
    products_raw = spark.read.csv(str(raw_instacart / "products.csv"), header=True, inferSchema=False)
    aisles_raw = spark.read.csv(str(raw_instacart / "aisles.csv"), header=True, inferSchema=False)
    departments_raw = spark.read.csv(str(raw_instacart / "departments.csv"), header=True, inferSchema=False)

    # Clean types and drop nulls
    orders = (
        orders_raw
        .select(
            F.col("order_id").cast(IntegerType()),
            F.col("user_id").cast(IntegerType()),
            F.col("eval_set"),
            F.col("order_number").cast(IntegerType()),
            F.col("order_dow").cast(IntegerType()),
            F.col("order_hour_of_day").cast(IntegerType()),
        )
        .dropna(subset=["order_id", "user_id"])
    )

    order_products = (
        prior_raw.unionByName(train_raw)
        .select(
            F.col("order_id").cast(IntegerType()),
            F.col("product_id").cast(IntegerType()),
            F.col("add_to_cart_order").cast(IntegerType()),
            F.col("reordered").cast(IntegerType()),
        )
        .dropna(subset=["order_id", "product_id"])
    )

    products = (
        products_raw
        .select(
            F.col("product_id").cast(IntegerType()),
            F.col("product_name"),
            F.col("aisle_id").cast(IntegerType()),
            F.col("department_id").cast(IntegerType()),
        )
        .dropna(subset=["product_id", "product_name"])
    )

    # Join order_products with orders to attach user_id, then hash-partition by user_id
    instacart_baskets = (
        order_products
        .join(orders.select("order_id", "user_id"), on="order_id", how="inner")
        .repartition(num_partitions, "user_id")
    )

    # Save cleaned Instacart Parquet tables
    print("Writing Instacart Parquet tables...")
    orders.repartition(num_partitions, "user_id").write.mode("overwrite").parquet(str(parquet_dir / "instacart_orders"))
    products.write.mode("overwrite").parquet(str(parquet_dir / "instacart_products"))
    aisles_raw.dropna().write.mode("overwrite").parquet(str(parquet_dir / "instacart_aisles"))
    departments_raw.dropna().write.mode("overwrite").parquet(str(parquet_dir / "instacart_departments"))
    instacart_baskets.write.mode("overwrite").parquet(str(parquet_dir / "instacart_order_products"))

    # --- Build Unified ALS Dataset: Instacart + Amazon Reviews (UNION) ---
    print("Processing Amazon Grocery Reviews CSV and building unified ALS dataset...")
    amazon_raw = spark.read.csv(str(raw_amazon_csv), header=True, inferSchema=False)
    amazon_cols = amazon_raw.columns
    print(f"Amazon columns detected: {amazon_cols}")

    # Expected columns for McAuley 2023 rating_only CSV: user_id, parent_asin, rating, timestamp
    u_col = amazon_cols[0]
    i_col = amazon_cols[1]
    r_col = amazon_cols[2]

    # Map string IDs to positive integer IDs with a large offset so they never collide with Instacart IDs
    AMAZON_ID_OFFSET = 10_000_000
    amazon_interactions = (
        amazon_raw
        .select(
            (F.abs(F.xxhash64(F.col(u_col))) % F.lit(50_000_000) + F.lit(AMAZON_ID_OFFSET)).cast(IntegerType()).alias("user_id"),
            (F.abs(F.xxhash64(F.col(i_col))) % F.lit(50_000_000) + F.lit(AMAZON_ID_OFFSET)).cast(IntegerType()).alias("item_id"),
            F.col(r_col).cast(DoubleType()).alias("interaction"),
            F.lit("amazon").alias("source"),
        )
        .dropna(subset=["user_id", "item_id", "interaction"])
        .filter((F.col("interaction") >= 1.0) & (F.col("interaction") <= 5.0))
    )

    # Instacart interaction score (1.0 to 5.0 scale) from purchase count + reordered count
    instacart_interactions = (
        instacart_baskets
        .groupBy("user_id", F.col("product_id").alias("item_id"))
        .agg(
            F.count("*").alias("purchase_count"),
            F.sum("reordered").alias("reorder_count"),
        )
        .withColumn(
            "interaction",
            F.least(
                F.lit(5.0),
                F.lit(1.0) + F.log1p(F.col("purchase_count") + F.col("reorder_count")),
            ).cast(DoubleType()),
        )
        .select("user_id", "item_id", "interaction", F.lit("instacart").alias("source"))
    )

    # Combine with UNION (as described in Progress Report Section I.B) & hash-partition by user_id
    unified_interactions = (
        instacart_interactions
        .unionByName(amazon_interactions)
        .repartition(num_partitions, "user_id")
    )
    unified_interactions.write.mode("overwrite").parquet(str(parquet_dir / "unified_interactions"))

    # --- Partition Balance / Skew Check ---
    print("Checking hash partition balance across worker partitions...")
    unified_pq = spark.read.parquet(str(parquet_dir / "unified_interactions"))
    part_counts = (
        unified_pq
        .withColumn("partition_id", F.spark_partition_id())
        .groupBy("partition_id")
        .count()
        .orderBy("partition_id")
        .collect()
    )
    with open(output_dir / "partition_distribution.csv", "w") as f:
        f.write("partition_id,row_count\n")
        for row in part_counts:
            f.write(f"{row['partition_id']},{row['count']}\n")

    counts_list = [r["count"] for r in part_counts]
    mean_rows = sum(counts_list) / len(counts_list)
    skew_ratio = max(counts_list) / min(counts_list) if min(counts_list) > 0 else 0.0
    print(f"Partitions: {len(counts_list)} | Mean rows/part: {mean_rows:,.0f} | Max/Min ratio: {skew_ratio:.3f}")

    # --- CSV vs Parquet Read Time & Storage Size Benchmark ---
    print("Benchmarking CSV vs Parquet read performance...")
    t0 = time.perf_counter()
    c_prior = spark.read.csv(str(raw_instacart / "order_products__prior.csv"), header=True).count()
    c_train = spark.read.csv(str(raw_instacart / "order_products__train.csv"), header=True).count()
    c_orders = spark.read.csv(str(raw_instacart / "orders.csv"), header=True).count()
    c_amazon = spark.read.csv(str(raw_amazon_csv), header=True).count()
    csv_read_sec = time.perf_counter() - t0

    t0 = time.perf_counter()
    p_baskets = spark.read.parquet(str(parquet_dir / "instacart_order_products")).count()
    p_orders = spark.read.parquet(str(parquet_dir / "instacart_orders")).count()
    p_unified = spark.read.parquet(str(parquet_dir / "unified_interactions")).count()
    parquet_read_sec = time.perf_counter() - t0

    # Also measure an analytical scan (filtering + aggregation) on CSV vs Parquet
    t0 = time.perf_counter()
    spark.read.csv(str(raw_instacart / "order_products__prior.csv"), header=True) \
        .select(F.col("reordered").cast(IntegerType())).agg(F.sum("reordered")).collect()
    spark.read.csv(str(raw_amazon_csv), header=True) \
        .select(F.col(r_col).cast(DoubleType())).agg(F.avg(r_col)).collect()
    csv_agg_sec = time.perf_counter() - t0

    t0 = time.perf_counter()
    spark.read.parquet(str(parquet_dir / "instacart_order_products")) \
        .select("reordered").agg(F.sum("reordered")).collect()
    spark.read.parquet(str(parquet_dir / "unified_interactions")) \
        .select("interaction").agg(F.avg("interaction")).collect()
    parquet_agg_sec = time.perf_counter() - t0

    instacart_csv_mb = get_dir_size_mb(raw_instacart)
    amazon_csv_mb = get_dir_size_mb(raw_amazon_csv)
    total_raw_csv_mb = instacart_csv_mb + amazon_csv_mb
    total_parquet_mb = get_dir_size_mb(parquet_dir)

    instacart_int_count = unified_pq.filter(F.col("source") == "instacart").count()
    amazon_int_count = unified_pq.filter(F.col("source") == "amazon").count()
    unique_products = spark.read.parquet(str(parquet_dir / "instacart_products")).count()

    summary = {
        "raw_csv_size_mb": round(total_raw_csv_mb, 2),
        "instacart_csv_size_mb": round(instacart_csv_mb, 2),
        "amazon_csv_size_mb": round(amazon_csv_mb, 2),
        "parquet_size_mb": round(total_parquet_mb, 2),
        "compression_ratio": round(total_raw_csv_mb / total_parquet_mb, 2),
        "csv_count_read_sec": round(csv_read_sec, 3),
        "parquet_count_read_sec": round(parquet_read_sec, 3),
        "csv_agg_scan_sec": round(csv_agg_sec, 3),
        "parquet_agg_scan_sec": round(parquet_agg_sec, 3),
        "agg_speedup_x": round(csv_agg_sec / parquet_agg_sec, 2),
        "instacart_orders": c_orders,
        "instacart_order_products_total": c_prior + c_train,
        "instacart_unique_products": unique_products,
        "amazon_reviews_rows": c_amazon,
        "unified_als_rows": p_unified,
        "unified_instacart_rows": instacart_int_count,
        "unified_amazon_rows": amazon_int_count,
        "num_partitions": len(counts_list),
        "partition_skew_max_min_ratio": round(skew_ratio, 3),
    }

    with open(output_dir / "etl_summary.json", "w") as f:
        json.dump(summary, f, indent=2)

    print("\n=== ETL & CSV vs Parquet Summary ===")
    print(json.dumps(summary, indent=2))

    spark.stop()


if __name__ == "__main__":
    main()
