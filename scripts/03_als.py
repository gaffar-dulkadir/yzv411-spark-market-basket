"""
Step 3: explicit-rating ALS on the unified (Instacart + Amazon) interactions.

This is the rating-prediction experiment of the original report (random 80/20
split, RMSE/MAE). Lecture 8 recommends splitting by time and ranking metrics
for purchase data; that evaluation is 07_als_implicit_ranking.py. This step is
kept for continuity and to show the MLlib tuning workflow:

  1. baseline first: predict the training mean of each source
  2. ALS with the default configuration (rank 10, regParam 0.1)
  3. TrainValidationSplit over rank x regParam on a sample of the training set
     ("sample, then full fit"), then the best configuration refit on all of it
  4. per-source RMSE/MAE for all three on exactly the same test rows,
     plus how many test rows each source loses to coldStartStrategy="drop"
  5. recommendation diversity (catalog coverage, list overlap) for a random
     user sample, and showcase users from light / medium / heavy activity groups

The tuned model is saved to <DATA_DIR>/models/als_explicit.
"""

import itertools
import time

from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.recommendation import ALS
from pyspark.ml.tuning import ParamGridBuilder, TrainValidationSplit
from pyspark.sql import functions as F
from pyspark.sql.window import Window

import settings as S
from common import finish, get_spark, output_path, plan_facts, require_inputs, save_plan, write_json, write_rows_csv

SOURCES = ["instacart", "amazon"]


def make_als(rank=S.ALS_RANK, reg=S.ALS_REG):
    return ALS(userCol="user_id", itemCol="item_id", ratingCol="interaction",
               rank=rank, maxIter=S.ALS_MAX_ITER, regParam=reg,
               numUserBlocks=S.ALS_BLOCKS, numItemBlocks=S.ALS_BLOCKS,
               coldStartStrategy="drop", nonnegative=True, seed=S.SEED)


def rmse_mae(df, rmse_eval, mae_eval):
    if df.isEmpty():
        return None, None
    return rmse_eval.evaluate(df), mae_eval.evaluate(df)


def top_n(model, users_df, items_df, bought_df, n=S.TOP_N):
    """Score every (user, item) candidate, drop already-bought items, keep the top n per user."""
    candidates = users_df.crossJoin(items_df).join(bought_df, on=["user_id", "item_id"], how="left_anti")
    w = Window.partitionBy("user_id").orderBy(F.desc("prediction"))
    return (model.transform(candidates)
            .withColumn("rank", F.row_number().over(w)).filter(F.col("rank") <= n)
            .select("user_id", "rank", "item_id", "product_name", F.round("prediction", 3).alias("predicted_score"))
            .orderBy("user_id", "rank").toPandas())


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
    unified_uri = S.data_uri("parquet", "unified_interactions")
    spark = get_spark("YZV411-03-ALS-Explicit")
    require_inputs(spark, [unified_uri], "Run 01_etl_parquet.py first.")

    interactions = spark.read.parquet(unified_uri)
    total_rows = interactions.count()
    train_df, test_df = interactions.randomSplit([0.8, 0.2], seed=S.SEED)
    train_df, test_df = train_df.cache(), test_df.cache()   # otherwise the random split is redone on every use
    train_count, test_count = train_df.count(), test_df.count()
    print(f"Total: {total_rows:,} | train: {train_count:,} | test: {test_count:,} (random split)")

    rmse_eval = RegressionEvaluator(metricName="rmse", labelCol="interaction", predictionCol="prediction")
    mae_eval = RegressionEvaluator(metricName="mae", labelCol="interaction", predictionCol="prediction")

    # ------------------------------------------------------------------
    # Tuning: TrainValidationSplit on a sample of the TRAINING set only
    # ------------------------------------------------------------------
    tune_df = train_df.sample(fraction=S.TUNE_SAMPLE_FRACTION, seed=S.SEED).cache()
    tune_rows = tune_df.count()
    tune_als = make_als()
    grid = (ParamGridBuilder()
            .addGrid(tune_als.rank, S.ALS_RANK_GRID)
            .addGrid(tune_als.regParam, S.ALS_REG_GRID)
            .build())
    print(f"Tuning: {len(grid)} settings on a {S.TUNE_SAMPLE_FRACTION:.0%} sample ({tune_rows:,} rows)...")
    t0 = time.perf_counter()
    tvs_model = TrainValidationSplit(estimator=tune_als, estimatorParamMaps=grid, evaluator=rmse_eval,
                                     trainRatio=0.8, seed=S.SEED).fit(tune_df)
    tune_sec = time.perf_counter() - t0
    tuning_rows = [{"rank": pm[tune_als.rank], "reg_param": pm[tune_als.regParam], "validation_rmse": round(m, 4)}
                   for pm, m in zip(grid, tvs_model.validationMetrics)]
    best = min(tuning_rows, key=lambda r: r["validation_rmse"])
    write_rows_csv("als_tuning.csv", tuning_rows, ["rank", "reg_param", "validation_rmse"])
    tune_df.unpersist()
    print(f"  best on validation: rank={best['rank']}, regParam={best['reg_param']} "
          f"(RMSE {best['validation_rmse']}) in {tune_sec:.1f}s")

    # ------------------------------------------------------------------
    # Final fits on the full training set: default configuration and tuned one
    # ------------------------------------------------------------------
    t0 = time.perf_counter()
    default_model = make_als().fit(train_df)
    default_sec = time.perf_counter() - t0
    if (best["rank"], best["reg_param"]) == (S.ALS_RANK, S.ALS_REG):
        model, train_sec = default_model, default_sec
    else:
        t0 = time.perf_counter()
        model = make_als(best["rank"], best["reg_param"]).fit(train_df)
        train_sec = time.perf_counter() - t0
    model.write().overwrite().save(S.data_uri("models", "als_explicit"))
    print(f"ALS trained: default {default_sec:.1f}s, tuned {train_sec:.1f}s")

    # ------------------------------------------------------------------
    # Evaluation on the same (non-cold-start) test rows for every model
    # ------------------------------------------------------------------
    t0 = time.perf_counter()
    predictions = model.transform(test_df).cache()
    evaluated_test_rows = predictions.count()
    overall_rmse, overall_mae = rmse_mae(predictions, rmse_eval, mae_eval)
    eval_sec = time.perf_counter() - t0
    keys = predictions.select("user_id", "item_id", "source")

    train_means = train_df.groupBy("source").agg(F.avg("interaction").alias("prediction"))
    baseline_preds = test_df.join(F.broadcast(train_means), "source").join(keys, ["user_id", "item_id", "source"])
    baseline_plan = save_plan(baseline_preds, "03_baseline_broadcast_join")
    default_preds = default_model.transform(test_df).join(keys, ["user_id", "item_id", "source"])
    base_rmse, base_mae = rmse_mae(baseline_preds, rmse_eval, mae_eval)
    default_rmse, default_mae = rmse_mae(default_preds, rmse_eval, mae_eval)

    test_by_source = {r["source"]: r["count"] for r in test_df.groupBy("source").count().collect()}
    eval_by_source = {r["source"]: r["count"] for r in predictions.groupBy("source").count().collect()}
    target_std = {r["source"]: r["std"] for r in
                  test_df.groupBy("source").agg(F.stddev("interaction").alias("std")).collect()}

    results, per_source = [], {}
    candidates = [("mean_baseline", baseline_preds),
                  (f"als_default_r{S.ALS_RANK}_reg{S.ALS_REG}", default_preds),
                  (f"als_tuned_r{best['rank']}_reg{best['reg_param']}", predictions)]
    for src in SOURCES + ["all"]:
        for name, preds in candidates:
            df = preds if src == "all" else preds.filter(F.col("source") == src)
            rmse, mae = rmse_mae(df, rmse_eval, mae_eval)
            results.append({"source": src, "model": name,
                            "rmse": round(rmse, 4) if rmse is not None else None,
                            "mae": round(mae, 4) if mae is not None else None})
        if src == "all":
            continue
        m = {r["model"]: r for r in results if r["source"] == src}
        b_rmse = m["mean_baseline"]["rmse"]
        t_rmse = m[candidates[2][0]]["rmse"]
        t_rows, e_rows = test_by_source.get(src, 0), eval_by_source.get(src, 0)
        per_source[src] = {
            "test_rows": t_rows, "evaluated_rows": e_rows,
            "cold_start_dropped_rows": t_rows - e_rows,
            "cold_start_dropped_share": round((t_rows - e_rows) / t_rows, 4) if t_rows else None,
            "target_std": round(target_std.get(src) or 0.0, 4),
            "model_rmse": t_rmse, "model_mae": m[candidates[2][0]]["mae"],
            "default_rmse": m[candidates[1][0]]["rmse"],
            "baseline_rmse": b_rmse, "baseline_mae": m["mean_baseline"]["mae"],
            "rmse_improvement_over_baseline_pct":
                round(100 * (b_rmse - t_rmse) / b_rmse, 2) if t_rmse is not None and b_rmse else None,
        }
    write_rows_csv("als_results.csv", results, ["source", "model", "rmse", "mae"])
    for r in results:
        print(f"  {r['source']:9s} {r['model']:28s} RMSE {r['rmse']}  MAE {r['mae']}")

    # ------------------------------------------------------------------
    # Recommendations: coverage / overlap and showcase users
    # ------------------------------------------------------------------
    print("\nGenerating recommendations for the diversity analysis and showcase users...")
    products = spark.read.parquet(S.data_uri("parquet", "instacart_products")).select(
        F.col("product_id").alias("item_id"), "product_name")
    instacart = interactions.filter(F.col("source") == "instacart")   # partition filter: one folder
    buyers = instacart.groupBy("item_id").agg(F.countDistinct("user_id").alias("buyers"))
    filtered_items = products.join(buyers.filter(F.col("buyers") >= S.MIN_ITEM_BUYERS), "item_id").select(
        "item_id", "product_name")
    n_all_items, n_filtered_items = products.count(), filtered_items.count()

    user_activity = instacart.groupBy("user_id").agg(F.count("*").alias("n_items"))
    q1, q2 = user_activity.approxQuantile("n_items", [1 / 3, 2 / 3], 0.001)
    strata = user_activity.withColumn(
        "activity", F.when(F.col("n_items") <= q1, "light").when(F.col("n_items") <= q2, "medium").otherwise("heavy"))
    w_rand = Window.partitionBy("activity").orderBy(F.rand(S.SEED))
    showcase_users = (strata.withColumn("r", F.row_number().over(w_rand)).filter(F.col("r") <= 2)
                      .select("user_id", "activity"))
    coverage_sample = user_activity.orderBy(F.rand(S.SEED)).limit(S.COVERAGE_USERS).select("user_id")

    def bought_by(users_df):
        return instacart.join(users_df.select("user_id"), "user_id").select("user_id", "item_id")

    cov_bought = bought_by(coverage_sample)
    recs_unfiltered = top_n(model, coverage_sample, products, cov_bought)
    recs_filtered = top_n(model, coverage_sample, filtered_items, cov_bought)
    diversity = {
        "unfiltered_candidates": {"eligible_items": n_all_items, **diversity_stats(recs_unfiltered, n_all_items)},
        f"min_{S.MIN_ITEM_BUYERS}_buyers": {"eligible_items": n_filtered_items,
                                            **diversity_stats(recs_filtered, n_filtered_items)},
    }
    print(f"Diversity: {diversity}")

    showcase = top_n(model, showcase_users.select("user_id"), filtered_items, bought_by(showcase_users))
    showcase = showcase.merge(showcase_users.toPandas(), on="user_id").rename(columns={"item_id": "product_id"})
    showcase[["user_id", "activity", "rank", "product_id", "product_name", "predicted_score"]].to_csv(
        output_path("sample_recommendations.csv"), index=False)

    metrics = {
        "split": "random 80/20 (rating prediction; the temporal evaluation is 07_als_implicit_ranking.py)",
        "total_interactions": total_rows, "train_rows": train_count, "test_rows": test_count,
        "evaluated_test_rows": evaluated_test_rows,
        "rank": best["rank"], "max_iter": S.ALS_MAX_ITER, "reg_param": best["reg_param"],
        "default_rank": S.ALS_RANK, "default_reg_param": S.ALS_REG,
        "tuning": {"method": "TrainValidationSplit(trainRatio=0.8)", "sample_fraction": S.TUNE_SAMPLE_FRACTION,
                   "sample_rows": tune_rows, "grid_size": len(grid), "tune_sec": round(tune_sec, 2),
                   "best_validation_rmse": best["validation_rmse"], "grid": tuning_rows},
        "train_sec": round(train_sec, 3), "default_train_sec": round(default_sec, 3),
        "eval_sec": round(eval_sec, 3),
        "overall_rmse": round(overall_rmse, 4), "overall_mae": round(overall_mae, 4),
        "overall_default_rmse": round(default_rmse, 4) if default_rmse is not None else None,
        "overall_baseline_rmse": round(base_rmse, 4), "overall_baseline_mae": round(base_mae, 4),
        "instacart_rmse": per_source["instacart"]["model_rmse"],
        "amazon_rmse": per_source["amazon"]["model_rmse"],
        "per_source": per_source,
        "min_item_buyers": S.MIN_ITEM_BUYERS,
        "recommendation_diversity": diversity,
        "plans": {"baseline_join": plan_facts(baseline_plan)},
        "model_path": S.data_uri("models", "als_explicit"),
    }
    write_json("als_metrics.json", metrics)

    print("\nShowcase top-5 recommendations:")
    for (uid, act), grp in showcase.groupby(["user_id", "activity"]):
        print(f"  User {uid} ({act}): " + ", ".join(grp.sort_values("rank")["product_name"]))

    finish(spark)


if __name__ == "__main__":
    main()
