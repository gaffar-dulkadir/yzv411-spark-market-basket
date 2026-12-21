"""
Step 2: Market Basket Analysis using Spark MLlib FP-Growth.

Loads Instacart Parquet data, builds integer product_id baskets per order_id
for memory-efficient distributed FP-Growth, tests multiple (minSupport, minConfidence)
settings, and maps top frequent itemsets and association rules back to product names.
"""

import json
import os
import time
from pathlib import Path

from pyspark.ml.fpm import FPGrowth
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main():
    base_dir = Path(os.environ.get("PROJECT_DIR", Path(__file__).resolve().parent.parent))
    data_dir = Path(os.environ.get("DATA_DIR", base_dir / "data"))
    output_dir = Path(os.environ.get("OUTPUT_DIR", base_dir / "outputs"))
    spark_master = os.environ.get("SPARK_MASTER", "spark://127.0.0.1:7077")

    output_dir.mkdir(parents=True, exist_ok=True)
    parquet_dir = data_dir / "parquet"

    spark = (
        SparkSession.builder
        .appName("YZV411-FPGrowth-Market-Basket")
        .master(spark_master)
        .config("spark.sql.shuffle.partitions", "32")
        .config("spark.driver.memory", "3g")
        .config("spark.executor.memory", "1800m")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    print("=" * 65)
    print("Loading Instacart Parquet data and building baskets (product_id)...")
    print("=" * 65)

    t0 = time.perf_counter()
    order_products = spark.read.parquet(str(parquet_dir / "instacart_order_products"))
    products_pdf = spark.read.parquet(str(parquet_dir / "instacart_products")).select("product_id", "product_name").toPandas()
    id_to_name = dict(zip(products_pdf["product_id"], products_pdf["product_name"]))

    baskets = (
        order_products
        .groupBy("order_id")
        .agg(F.collect_set("product_id").alias("items"))
        .cache()
    )
    total_baskets = baskets.count()
    basket_prep_sec = time.perf_counter() - t0
    print(f"Total shopping baskets prepared: {total_baskets:,} in {basket_prep_sec:.2f}s")

    # Test different minSupport and minConfidence combinations
    configs = [
        (0.015, 0.20),
        (0.010, 0.20),
        (0.005, 0.20),
        (0.005, 0.30),
    ]

    experiment_rows = []
    best_freq_pdf = None
    best_rules_pdf = None
    best_cfg = (0.005, 0.20)

    for min_sup, min_conf in configs:
        t_start = time.perf_counter()
        fp = FPGrowth(itemsCol="items", minSupport=min_sup, minConfidence=min_conf)
        model = fp.fit(baskets)
        freq_count = model.freqItemsets.count()
        rules_count = model.associationRules.count()
        elapsed = time.perf_counter() - t_start

        print(
            f"minSupport={min_sup:.3f}, minConfidence={min_conf:.2f} -> "
            f"freqItemsets={freq_count:,}, rules={rules_count:,}, time={elapsed:.2f}s"
        )
        experiment_rows.append({
            "min_support": min_sup,
            "min_confidence": min_conf,
            "frequent_itemsets": freq_count,
            "association_rules": rules_count,
            "runtime_sec": round(elapsed, 3),
        })

        if (min_sup, min_conf) == best_cfg:
            best_freq_pdf = (
                model.freqItemsets
                .withColumn("itemset_size", F.size("items"))
                .withColumn("support", F.col("freq") / F.lit(total_baskets))
                .orderBy(F.desc("freq"))
                .limit(25)
                .toPandas()
            )
            best_rules_pdf = (
                model.associationRules
                .orderBy(F.desc("lift"), F.desc("confidence"))
                .limit(30)
                .toPandas()
            )

    # Save experiment comparison table
    with open(output_dir / "fpgrowth_experiments.csv", "w") as f:
        f.write("min_support,min_confidence,frequent_itemsets,association_rules,runtime_sec\n")
        for r in experiment_rows:
            f.write(
                f"{r['min_support']},{r['min_confidence']},"
                f"{r['frequent_itemsets']},{r['association_rules']},{r['runtime_sec']}\n"
            )

    # Map product_id arrays back to human-readable product names
    def names_str(ids):
        return " + ".join(id_to_name.get(int(pid), str(pid)) for pid in ids)

    best_freq_pdf["items_str"] = best_freq_pdf["items"].apply(names_str)
    best_freq_pdf[["items_str", "itemset_size", "freq", "support"]].to_csv(
        output_dir / "top_frequent_itemsets.csv", index=False
    )

    best_rules_pdf["antecedent_str"] = best_rules_pdf["antecedent"].apply(names_str)
    best_rules_pdf["consequent_str"] = best_rules_pdf["consequent"].apply(names_str)
    best_rules_pdf[["antecedent_str", "consequent_str", "support", "confidence", "lift"]].to_csv(
        output_dir / "association_rules.csv", index=False
    )

    summary = {
        "total_baskets": total_baskets,
        "basket_prep_sec": round(basket_prep_sec, 3),
        "main_config": {"min_support": best_cfg[0], "min_confidence": best_cfg[1]},
        "experiments": experiment_rows,
    }
    with open(output_dir / "fpgrowth_summary.json", "w") as f:
        json.dump(summary, f, indent=2)

    print("\nTop 10 Association Rules (by Lift):")
    for _, row in best_rules_pdf.head(10).iterrows():
        print(
            f"  {row['antecedent_str']}  ==>  {row['consequent_str']} "
            f"(sup={row['support']:.4f}, conf={row['confidence']:.3f}, lift={row['lift']:.2f})"
        )

    baskets.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
