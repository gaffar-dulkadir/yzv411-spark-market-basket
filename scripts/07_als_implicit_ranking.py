"""
Step 7: next-basket recommendation evaluated as a RANKING task.

Instacart ships with a temporal split: eval_set='prior' holds each user's past
orders and eval_set='train' holds each user's LAST order. Following Lecture 8
("split by time, not randomly"; "tuning on the test set gives an optimistic
score") the data is used in three time-ordered parts:

    tuning-train : prior orders except each user's last prior order
    validation   : each user's last prior order    -> choose hyperparameters
    test         : each user's 'train' order        -> measured once, at the end

Models compared on exactly the same users, with RankingEvaluator
(Precision@K, Recall@K, NDCG@K, MAP@K):

  * global_popularity   - everyone gets the K best-selling products (baseline)
  * personal_popularity - each user's own K most-purchased products (a strong
                          baseline: most items in an Instacart basket are re-orders)
  * explicit_als        - the default configuration of 03_als.py on the 1 + ln(2c) score
  * implicit_als        - implicitPrefs=True on purchase counts (Hu, Koren & Volinsky, 2008);
                          rank, alpha and regParam chosen on the validation orders

Previously purchased products are NOT excluded: re-ordering is exactly what
next-basket prediction has to capture. The chosen implicit model is saved to
<DATA_DIR>/models/als_implicit.
"""

import itertools
import time

from pyspark.ml.evaluation import RankingEvaluator
from pyspark.ml.recommendation import ALS
from pyspark.sql import functions as F
from pyspark.sql.window import Window

import settings as S
from common import finish, get_spark, plan_facts, require_inputs, save_plan, write_json, write_rows_csv

METRICS = ["precisionAtK", "recallAtK", "ndcgAtK", "meanAveragePrecisionAtK"]


def as_double_array(col):
    return F.transform(col, lambda x: x.cast("double"))


def purchase_counts(lines):
    return (lines.groupBy("user_id", F.col("product_id").alias("item_id"))
            .agg(F.count("*").cast("float").alias("purchase_count"))
            .withColumn("score", F.least(F.lit(5.0), F.lit(1.0) + F.log(F.lit(2.0) * F.col("purchase_count")))))


def basket_labels(lines):
    return lines.groupBy("user_id").agg(as_double_array(F.collect_set("product_id")).alias("label"))


def evaluate(pred_df, labels_df, k):
    """pred_df: (user_id, prediction array<int>), labels_df: (user_id, label array<double>)."""
    joined = (labels_df.join(pred_df, "user_id", "left")
              .withColumn("prediction", F.coalesce(as_double_array(F.col("prediction")),
                                                   F.array().cast("array<double>"))))
    out = {m: round(RankingEvaluator(predictionCol="prediction", labelCol="label", metricName=m, k=k)
                    .evaluate(joined), 5) for m in METRICS}
    out["distinct_items_recommended"] = pred_df.select(F.explode("prediction")).distinct().count()
    return out


def als_recs(model, users_df, k):
    return (model.recommendForUserSubset(users_df, k)
            .select("user_id", F.col("recommendations.item_id").alias("prediction")))


def implicit_als(rank, alpha, reg):
    return ALS(userCol="user_id", itemCol="item_id", ratingCol="purchase_count", implicitPrefs=True,
               alpha=alpha, rank=rank, maxIter=S.IMPLICIT_MAX_ITER, regParam=reg,
               coldStartStrategy="drop", seed=S.SEED)


def main():
    op_uri = S.data_uri("parquet", "instacart_order_products")
    spark = get_spark("YZV411-07-Next-Basket-Ranking")
    require_inputs(spark, [op_uri], "Run 01_etl_parquet.py first.")
    k = S.TOP_K

    op = spark.read.parquet(op_uri)
    if "order_number" not in op.columns:
        raise SystemExit("instacart_order_products has no order_number column - re-run 01_etl_parquet.py.")
    prior = op.filter(F.col("eval_set") == "prior")   # partitionBy("eval_set"): only one folder is read
    prior_plan = save_plan(prior.groupBy("user_id").count(), "07_prior_partition_filter")
    test_lines = op.filter(F.col("eval_set") == "train")

    # Time-ordered validation: each user's last prior order
    last_prior = prior.groupBy("user_id").agg(F.max("order_number").alias("last_prior"))
    prior_l = prior.join(last_prior, "user_id")
    tune_lines = prior_l.filter(F.col("order_number") < F.col("last_prior"))
    val_lines = prior_l.filter(F.col("order_number") == F.col("last_prior"))

    eval_users = (test_lines.select("user_id").distinct()
                  .join(tune_lines.select("user_id").distinct(), "user_id")   # users with tuning history
                  .orderBy(F.rand(S.SEED)).limit(S.EVAL_USERS).cache())
    test_labels = basket_labels(test_lines).join(eval_users, "user_id").cache()
    val_labels = basket_labels(val_lines).join(eval_users, "user_id").cache()
    prior_counts = purchase_counts(prior).cache()
    tune_counts = purchase_counts(tune_lines).cache()
    n_eval = test_labels.count()
    print(f"Prior (user,item) pairs: {prior_counts.count():,} | tuning pairs: {tune_counts.count():,} | "
          f"evaluation users: {n_eval:,} | K={k}")

    # ------------------------------------------------------------------
    # 1. Tune implicit ALS on the validation orders
    # ------------------------------------------------------------------
    tuning = []
    grid = list(itertools.product(S.IMPLICIT_RANK_GRID, S.IMPLICIT_ALPHA_GRID, S.IMPLICIT_REG_GRID))
    print(f"Tuning implicit ALS: {len(grid)} settings, selected by validation NDCG@{k}...")
    for rank, alpha, reg in grid:
        t0 = time.perf_counter()
        m = implicit_als(rank, alpha, reg).fit(tune_counts)
        res = evaluate(als_recs(m, eval_users, k), val_labels, k)
        tuning.append({"rank": rank, "alpha": alpha, "reg_param": reg, **res,
                       "fit_eval_sec": round(time.perf_counter() - t0, 2)})
        print(f"  rank={rank:3d} alpha={alpha:5.1f} reg={reg:.2f} -> val NDCG@{k}={res['ndcgAtK']:.4f}")
    write_rows_csv("ranking_tuning.csv", tuning,
                   ["rank", "alpha", "reg_param"] + METRICS + ["distinct_items_recommended", "fit_eval_sec"])
    best = max(tuning, key=lambda r: r["ndcgAtK"])

    # ------------------------------------------------------------------
    # 2. Final models on all prior orders, measured once on the test orders
    # ------------------------------------------------------------------
    results = []

    def record(name, pred_df, fit_sec=None, extra=None):
        t0 = time.perf_counter()
        metrics = evaluate(pred_df, test_labels, k)
        results.append({"model": name, "k": k, **metrics,
                        "fit_sec": round(fit_sec, 2) if fit_sec is not None else None,
                        "eval_sec": round(time.perf_counter() - t0, 2), **(extra or {})})
        print(f"  {name:24s} P@{k}={metrics['precisionAtK']:.4f}  R@{k}={metrics['recallAtK']:.4f}  "
              f"NDCG@{k}={metrics['ndcgAtK']:.4f}  items={metrics['distinct_items_recommended']}")

    print("Test set (each user's last order):")
    top_global = [r["item_id"] for r in prior_counts.groupBy("item_id").agg(F.sum("purchase_count").alias("n"))
                  .orderBy(F.desc("n"), "item_id").limit(k).collect()]
    record("global_popularity", eval_users.withColumn("prediction", F.array(*[F.lit(i) for i in top_global])))

    w = Window.partitionBy("user_id").orderBy(F.desc("purchase_count"), "item_id")
    personal = (prior_counts.join(eval_users, "user_id")
                .withColumn("r", F.row_number().over(w)).filter(F.col("r") <= k)
                .groupBy("user_id").agg(F.sort_array(F.collect_list(F.struct("r", "item_id"))).alias("s"))
                .select("user_id", F.col("s.item_id").alias("prediction")))
    record("personal_popularity", personal)

    t0 = time.perf_counter()
    explicit = ALS(userCol="user_id", itemCol="item_id", ratingCol="score", rank=S.ALS_RANK,
                   maxIter=S.ALS_MAX_ITER, regParam=S.ALS_REG, nonnegative=True, coldStartStrategy="drop",
                   seed=S.SEED).fit(prior_counts)
    record(f"explicit_als_r{S.ALS_RANK}", als_recs(explicit, eval_users, k), time.perf_counter() - t0,
           {"rank": S.ALS_RANK, "reg_param": S.ALS_REG})

    t0 = time.perf_counter()
    implicit = implicit_als(best["rank"], best["alpha"], best["reg_param"]).fit(prior_counts)
    fit_sec = time.perf_counter() - t0
    implicit.write().overwrite().save(S.data_uri("models", "als_implicit"))
    record(f"implicit_als_r{best['rank']}", als_recs(implicit, eval_users, k), fit_sec,
           {"rank": best["rank"], "alpha": best["alpha"], "reg_param": best["reg_param"]})

    write_rows_csv("ranking_metrics.csv", results,
                   ["model", "k"] + METRICS + ["distinct_items_recommended", "fit_sec", "eval_sec"])
    write_json("ranking_metrics.json", {
        "task": "next-basket: train on eval_set=prior, predict the products of each user's last (train) order",
        "split": "temporal: tuning-train / validation = last prior order / test = train order",
        "k": k, "eval_users": n_eval, "seed": S.SEED,
        "selection_metric": "validation ndcgAtK",
        "best_implicit": {key: best[key] for key in ("rank", "alpha", "reg_param", "ndcgAtK")},
        "tuning": tuning,
        "results": results,
        "plans": {"prior_filter": plan_facts(prior_plan)},
        "model_path": S.data_uri("models", "als_implicit"),
    })

    finish(spark)


if __name__ == "__main__":
    main()
