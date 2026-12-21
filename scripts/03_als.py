"""
Step 3: Explicit-rating ALS on the unified (Instacart + Amazon) interactions.

Kept for comparability with the original report (80/20 random split, RMSE/MAE),
but now reported together with what is needed to interpret it:

  * K3a - a per-source mean-rating baseline and the target's standard deviation,
          so RMSE can be judged against "predict the average",
  * m3  - how many test rows each source loses to coldStartStrategy="drop",
  * Ö1  - recommendation quality beyond a handful of examples: catalog coverage
          and list overlap (Jaccard) for a random user sample, with and without
          a minimum-buyers filter on candidate items; showcase users are drawn
          from light / medium / heavy activity terciles instead of the top-5
          heaviest users.

The ranking-based, temporally split evaluation lives in 07_als_implicit_ranking.py.
"""

import itertools
import os
import time

from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.recommendation import ALS
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from common import get_paths, get_spark, write_json

SEED = 42
TOP_N = 5


def evaluate_rmse_mae(df, rmse_eval, mae_eval):
    if df.rdd.isEmpty():
        return None, None
    return rmse_eval.evaluate(df), mae_eval.evaluate(df)


def top_n(model, users_df, items_df, bought_df, n=TOP_N):
    """Score every (user, item) candidate, drop already-bought items, keep top-n."""
    candidates = users_df.crossJoin(items_df).join(bought_df, on=["user_id", "item_id"], how="left_anti")
    w = Window.partitionBy("user_id").orderBy(F.desc("prediction"))
    return (
        model.transform(candidates)
        .withColumn("rank", F.row_number().over(w))
        .filter(F.col("rank") <= n)
        .select("user_id", "rank", "item_id", "product_name", F.round("prediction", 3).alias("predicted_score"))
        .orderBy("user_id", "rank")
        .toPandas()
    )


def diversity_stats(recs_pdf, eligible_items):
    lists = [set(g["item_id"]) for _, g in recs_pdf.groupby("user_id")]
    distinct = set().union(*lists) if lists else set()
    jaccards = [len(a & b) / len(a | b) for a, b in itertools.combinations(lists, 2)]
    return {
        "users": len(lists),
        "distinct_items_recommended": len(distinct),
        "catalog_coverage": round(len(distinct) / eligible_items, 6) if eligible_items else 0.0,
        "mean_pairwise_jaccard": round(sum(jaccards) / len(jaccards), 4) if jaccards else None,
    }


def main():
    _, data_dir, output_dir = get_paths()
    parquet_dir = data_dir / "parquet"
    min_item_buyers = int(os.environ.get("MIN_ITEM_BUYERS", "50"))
    coverage_users = int(os.environ.get("COVERAGE_USERS", "200"))

    spark = get_spark("YZV411-ALS-Recommendation")

    print("=" * 65)
    print("Loading unified interactions for explicit ALS...")
    print("=" * 65)

    interactions = spark.read.parquet(str(parquet_dir / "unified_interactions"))
    total_rows = interactions.count()

    train_df, test_df = interactions.randomSplit([0.8, 0.2], seed=SEED)
    train_df.cache()
    test_df.cache()
    train_count, test_count = train_df.count(), test_df.count()
    print(f"Total: {total_rows:,} | Train: {train_count:,} | Test: {test_count:,}")

    als = ALS(
        userCol="user_id", itemCol="item_id", ratingCol="interaction",
        rank=10, maxIter=10, regParam=0.1, numUserBlocks=16, numItemBlocks=16,
        coldStartStrategy="drop", nonnegative=True, seed=SEED,
    )
    print("Training ALS (rank=10, maxIter=10, regParam=0.1)...")
    t0 = time.perf_counter()
    model = als.fit(train_df)
    train_sec = time.perf_counter() - t0
    print(f"ALS training completed in {train_sec:.2f}s")

    # ------------------------------------------------------------------
    # Evaluation: model vs. per-source mean baseline (K3a), cold-start drops (m3)
    # ------------------------------------------------------------------
    t0 = time.perf_counter()
    predictions = model.transform(test_df).cache()
    rmse_eval = RegressionEvaluator(metricName="rmse", labelCol="interaction", predictionCol="prediction")
    mae_eval = RegressionEvaluator(metricName="mae", labelCol="interaction", predictionCol="prediction")
    overall_rmse, overall_mae = evaluate_rmse_mae(predictions, rmse_eval, mae_eval)
    evaluated_test_rows = predictions.count()
    eval_sec = time.perf_counter() - t0

    train_means = train_df.groupBy("source").agg(F.avg("interaction").alias("mu"))
    baseline_preds = test_df.join(train_means, "source").withColumn("prediction", F.col("mu"))
    # Baseline is evaluated on the same (non-cold-start) rows as the model, for a fair comparison
    baseline_same_rows = baseline_preds.join(predictions.select("user_id", "item_id", "source"),
                                             ["user_id", "item_id", "source"], "inner")
    base_rmse, base_mae = evaluate_rmse_mae(baseline_same_rows, rmse_eval, mae_eval)

    test_by_source = {r["source"]: r["count"] for r in test_df.groupBy("source").count().collect()}
    eval_by_source = {r["source"]: r["count"] for r in predictions.groupBy("source").count().collect()}
    target_std = {r["source"]: r["std"] for r in
                  test_df.groupBy("source").agg(F.stddev("interaction").alias("std")).collect()}

    per_source = {}
    for src in ["instacart", "amazon"]:
        m_rmse, m_mae = evaluate_rmse_mae(predictions.filter(F.col("source") == src), rmse_eval, mae_eval)
        b_rmse, b_mae = evaluate_rmse_mae(baseline_same_rows.filter(F.col("source") == src), rmse_eval, mae_eval)
        t_rows, e_rows = test_by_source.get(src, 0), eval_by_source.get(src, 0)
        per_source[src] = {
            "test_rows": t_rows,
            "evaluated_rows": e_rows,
            "cold_start_dropped_rows": t_rows - e_rows,
            "cold_start_dropped_share": round((t_rows - e_rows) / t_rows, 4) if t_rows else None,
            "target_std": round(target_std.get(src) or 0.0, 4),
            "model_rmse": round(m_rmse, 4) if m_rmse is not None else None,
            "model_mae": round(m_mae, 4) if m_mae is not None else None,
            "baseline_rmse": round(b_rmse, 4) if b_rmse is not None else None,
            "baseline_mae": round(b_mae, 4) if b_mae is not None else None,
            "rmse_improvement_over_baseline_pct":
                round(100 * (b_rmse - m_rmse) / b_rmse, 2) if m_rmse is not None and b_rmse else None,
        }
        print(f"{src:9s}: RMSE {m_rmse:.4f} vs baseline {b_rmse:.4f} | target std {per_source[src]['target_std']}"
              f" | cold-start dropped {per_source[src]['cold_start_dropped_share']}")

    # ------------------------------------------------------------------
    # Recommendations: diversity / coverage + stratified showcase users (Ö1)
    # ------------------------------------------------------------------
    print("\nGenerating recommendations for coverage analysis and showcase users...")
    products = spark.read.parquet(str(parquet_dir / "instacart_products")).select(
        F.col("product_id").alias("item_id"), "product_name")
    instacart = interactions.filter(F.col("source") == "instacart")
    buyers = instacart.groupBy("item_id").agg(F.countDistinct("user_id").alias("buyers"))
    all_items = products
    filtered_items = products.join(buyers.filter(F.col("buyers") >= min_item_buyers), "item_id").select(
        "item_id", "product_name")
    n_all_items, n_filtered_items = all_items.count(), filtered_items.count()

    user_activity = instacart.groupBy("user_id").agg(F.count("*").alias("n_items"))
    q1, q2 = user_activity.approxQuantile("n_items", [1 / 3, 2 / 3], 0.001)
    strata = user_activity.withColumn(
        "activity", F.when(F.col("n_items") <= q1, "light").when(F.col("n_items") <= q2, "medium").otherwise("heavy"))
    w_rand = Window.partitionBy("activity").orderBy(F.rand(SEED))
    showcase_users = (strata.withColumn("r", F.row_number().over(w_rand)).filter(F.col("r") <= 2)
                      .select("user_id", "activity"))
    coverage_sample = user_activity.orderBy(F.rand(SEED)).limit(coverage_users).select("user_id")

    def bought_by(users_df):
        return instacart.join(users_df.select("user_id"), "user_id").select("user_id", "item_id")

    cov_bought = bought_by(coverage_sample)
    recs_unfiltered = top_n(model, coverage_sample, all_items, cov_bought)
    recs_filtered = top_n(model, coverage_sample, filtered_items, cov_bought)
    diversity = {
        "unfiltered_candidates": {"eligible_items": n_all_items, **diversity_stats(recs_unfiltered, n_all_items)},
        f"min_{min_item_buyers}_buyers": {"eligible_items": n_filtered_items,
                                          **diversity_stats(recs_filtered, n_filtered_items)},
    }
    print(f"Diversity: {diversity}")

    showcase = top_n(model, showcase_users.select("user_id"), filtered_items, bought_by(showcase_users))
    showcase = showcase.merge(showcase_users.toPandas(), on="user_id")
    showcase = showcase.rename(columns={"item_id": "product_id"})
    showcase[["user_id", "activity", "rank", "product_id", "product_name", "predicted_score"]].to_csv(
        output_dir / "sample_recommendations.csv", index=False)

    metrics = {
        "total_interactions": total_rows,
        "train_rows": train_count,
        "test_rows": test_count,
        "evaluated_test_rows": evaluated_test_rows,
        "rank": 10, "max_iter": 10, "reg_param": 0.1,
        "train_sec": round(train_sec, 3),
        "eval_sec": round(eval_sec, 3),
        "overall_rmse": round(overall_rmse, 4),
        "overall_mae": round(overall_mae, 4),
        "overall_baseline_rmse": round(base_rmse, 4),
        "overall_baseline_mae": round(base_mae, 4),
        "instacart_rmse": per_source["instacart"]["model_rmse"],
        "amazon_rmse": per_source["amazon"]["model_rmse"],
        "per_source": per_source,
        "min_item_buyers": min_item_buyers,
        "recommendation_diversity": diversity,
    }
    write_json(output_dir / "als_metrics.json", metrics)

    print("\nShowcase Top-5 recommendations:")
    for (uid, act), grp in showcase.groupby(["user_id", "activity"]):
        print(f"  User {uid} ({act}): " + ", ".join(grp.sort_values("rank")["product_name"]))

    predictions.unpersist()
    train_df.unpersist()
    test_df.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
