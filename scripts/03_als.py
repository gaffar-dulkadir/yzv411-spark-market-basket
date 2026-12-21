"""
Step 3: Personalized Product Recommendation using Spark MLlib ALS.

Loads the unified (user_id, item_id, interaction) Parquet dataset
(Instacart + Amazon Reviews combined with UNION), splits 80% train / 20% test,
trains ALS collaborative filtering, computes RMSE & MAE, and generates
top-5 product recommendations for sample Instacart users.
"""

import json
import os
import time
from pathlib import Path

from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.recommendation import ALS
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
        .appName("YZV411-ALS-Recommendation")
        .master(spark_master)
        .config("spark.sql.shuffle.partitions", "32")
        .config("spark.driver.memory", "3g")
        .config("spark.executor.memory", "1800m")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    print("=" * 65)
    print("Loading Unified Interactions Parquet for ALS...")
    print("=" * 65)

    interactions = spark.read.parquet(str(parquet_dir / "unified_interactions"))
    total_rows = interactions.count()

    # 80% Train / 20% Test split
    train_df, test_df = interactions.randomSplit([0.8, 0.2], seed=42)
    train_count = train_df.count()
    test_count = test_df.count()
    print(f"Total interactions: {total_rows:,} | Train (80%): {train_count:,} | Test (20%): {test_count:,}")

    # Train ALS model
    als = ALS(
        userCol="user_id",
        itemCol="item_id",
        ratingCol="interaction",
        rank=10,
        maxIter=10,
        regParam=0.1,
        numUserBlocks=16,
        numItemBlocks=16,
        coldStartStrategy="drop",
        nonnegative=True,
        seed=42,
    )

    print("Training ALS model (rank=10, maxIter=10, regParam=0.1)...")
    t0 = time.perf_counter()
    model = als.fit(train_df)
    train_sec = time.perf_counter() - t0
    print(f"ALS training completed in {train_sec:.2f}s")

    # Evaluate on 20% Test set
    t0 = time.perf_counter()
    predictions = model.transform(test_df).cache()
    rmse_eval = RegressionEvaluator(metricName="rmse", labelCol="interaction", predictionCol="prediction")
    mae_eval = RegressionEvaluator(metricName="mae", labelCol="interaction", predictionCol="prediction")

    overall_rmse = rmse_eval.evaluate(predictions)
    overall_mae = mae_eval.evaluate(predictions)
    instacart_rmse = rmse_eval.evaluate(predictions.filter(F.col("source") == "instacart"))
    amazon_rmse = rmse_eval.evaluate(predictions.filter(F.col("source") == "amazon"))
    evaluated_test_rows = predictions.count()
    eval_sec = time.perf_counter() - t0

    print(f"Overall Test RMSE : {overall_rmse:.4f} (MAE: {overall_mae:.4f})")
    print(f"Instacart RMSE    : {instacart_rmse:.4f}")
    print(f"Amazon RMSE       : {amazon_rmse:.4f}")
    print(f"Evaluated rows    : {evaluated_test_rows:,} (after coldStartStrategy='drop')")

    # Generate Top-5 Instacart Product Recommendations for 5 active Instacart users
    # (score over the Instacart product catalog and exclude already-purchased items)
    print("\nGenerating Top-5 product recommendations for 5 sample Instacart users...")
    products = spark.read.parquet(str(parquet_dir / "instacart_products")).select("product_id", "product_name")

    sample_users = (
        interactions
        .filter(F.col("source") == "instacart")
        .groupBy("user_id")
        .count()
        .orderBy(F.desc("count"))
        .limit(5)
        .select("user_id")
    )

    already_bought = (
        interactions
        .filter(F.col("source") == "instacart")
        .join(sample_users, on="user_id", how="inner")
        .select("user_id", "item_id")
    )

    candidates = (
        sample_users
        .crossJoin(products.select(F.col("product_id").alias("item_id"), "product_name"))
        .join(already_bought, on=["user_id", "item_id"], how="left_anti")
    )

    from pyspark.sql.window import Window
    w = Window.partitionBy("user_id").orderBy(F.desc("prediction"))
    recs_flat = (
        model.transform(candidates)
        .withColumn("rank", F.row_number().over(w))
        .filter(F.col("rank") <= 5)
        .select(
            "user_id",
            "rank",
            F.col("item_id").alias("product_id"),
            "product_name",
            F.round(F.col("prediction"), 3).alias("predicted_score"),
        )
        .orderBy("user_id", "rank")
        .toPandas()
    )

    recs_flat.to_csv(output_dir / "sample_recommendations.csv", index=False)

    print("\nSample Top-5 Recommendations:")
    for uid, grp in recs_flat.groupby("user_id"):
        print(f"  User {uid}:")
        for _, r in grp.iterrows():
            print(f"    #{r['rank']}: {r['product_name']} (pred={r['predicted_score']:.3f})")

    metrics = {
        "total_interactions": total_rows,
        "train_rows": train_count,
        "test_rows": test_count,
        "evaluated_test_rows": evaluated_test_rows,
        "rank": 10,
        "max_iter": 10,
        "reg_param": 0.1,
        "train_sec": round(train_sec, 3),
        "eval_sec": round(eval_sec, 3),
        "overall_rmse": round(overall_rmse, 4),
        "overall_mae": round(overall_mae, 4),
        "instacart_rmse": round(instacart_rmse, 4),
        "amazon_rmse": round(amazon_rmse, 4),
    }
    with open(output_dir / "als_metrics.json", "w") as f:
        json.dump(metrics, f, indent=2)

    predictions.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
