"""
Step 7: Next-basket recommendation evaluated as a RANKING task (review finding K3b).

Instacart ships with a natural temporal split: eval_set='prior' holds each
user's past orders and eval_set='train' holds each user's LAST order. We train
on 'prior' purchase counts and ask every model to rank products for the last
order, then measure ranking quality with Spark's RankingEvaluator:

    Precision@K, Recall@K, NDCG@K, MAP@K

Models compared on exactly the same users:
  * global_popularity   - everyone gets the K best-selling products (baseline)
  * personal_popularity - each user's own K most-purchased products (strong
                          Instacart baseline: most items in a basket are re-orders)
  * explicit_als        - the configuration of 03_als.py (rank 10, RMSE-trained
                          on the 1 + ln(2c) score)
  * implicit_als_r{R}   - implicitPrefs=True on raw purchase counts
                          (Hu, Koren & Volinsky, 2008), one entry per rank in ALS_RANKS

Note: unlike 03_als.py, previously purchased products are NOT excluded, because
re-ordering is exactly what next-basket prediction has to capture.
"""

import os
import time

from pyspark.ml.evaluation import RankingEvaluator
from pyspark.ml.recommendation import ALS
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from common import get_paths, get_spark, write_json

SEED = 42
METRICS = ["precisionAtK", "recallAtK", "ndcgAtK", "meanAveragePrecisionAtK"]


def as_double_array(col):
    return F.transform(col, lambda x: x.cast("double"))


def evaluate(pred_df, labels_df, k):
    """pred_df: (user_id, prediction array<int>) - labels_df: (user_id, label array<double>)."""
    joined = (labels_df.join(pred_df, "user_id", "left")
              .withColumn("prediction", F.coalesce(as_double_array(F.col("prediction")),
                                                   F.array().cast("array<double>"))))
    out = {}
    for m in METRICS:
        ev = RankingEvaluator(predictionCol="prediction", labelCol="label", metricName=m, k=k)
        out[m] = round(ev.evaluate(joined), 5)
    distinct_items = pred_df.select(F.explode("prediction").alias("i")).distinct().count()
    out["distinct_items_recommended"] = distinct_items
    return out


def als_recs(model, users_df, k):
    return (model.recommendForUserSubset(users_df, k)
            .select("user_id", F.col("recommendations.item_id").alias("prediction")))


def main():
    _, data_dir, output_dir = get_paths()
    parquet_dir = data_dir / "parquet"
    k = int(os.environ.get("TOP_K", "10"))
    eval_users_n = int(os.environ.get("EVAL_USERS", "20000"))
    ranks = [int(r) for r in os.environ.get("ALS_RANKS", "32").split(",")]
    alpha = float(os.environ.get("ALS_ALPHA", "40"))
    reg = float(os.environ.get("ALS_REG", "0.1"))
    max_iter = int(os.environ.get("ALS_MAX_ITER", "10"))

    spark = get_spark("YZV411-ALS-Implicit-Ranking")

    op = spark.read.parquet(str(parquet_dir / "instacart_order_products"))
    if "eval_set" not in op.columns:
        raise RuntimeError("instacart_order_products has no eval_set column - re-run 01_etl_parquet.py first.")

    prior_counts = (
        op.filter(F.col("eval_set") == "prior")
        .groupBy("user_id", F.col("product_id").alias("item_id"))
        .agg(F.count("*").cast("float").alias("purchase_count"))
        .withColumn("score", F.least(F.lit(5.0), F.lit(1.0) + F.log(F.lit(2.0) * F.col("purchase_count"))))
        .cache()
    )
    labels_all = (op.filter(F.col("eval_set") == "train")
                  .groupBy("user_id").agg(as_double_array(F.collect_set("product_id")).alias("label")))
    eval_users = labels_all.select("user_id").orderBy(F.rand(SEED)).limit(eval_users_n).cache()
    labels = labels_all.join(eval_users, "user_id").cache()
    n_eval = labels.count()
    n_train_pairs = prior_counts.count()
    print(f"Prior (user,item) pairs: {n_train_pairs:,} | evaluation users: {n_eval:,} | K={k}")

    results = []

    def record(name, pred_df, fit_sec=None, extra=None):
        t0 = time.perf_counter()
        metrics = evaluate(pred_df, labels, k)
        row = {"model": name, "k": k, **metrics,
               "fit_sec": round(fit_sec, 2) if fit_sec is not None else None,
               "eval_sec": round(time.perf_counter() - t0, 2), **(extra or {})}
        results.append(row)
        print(f"  {name:22s} P@{k}={metrics['precisionAtK']:.4f}  R@{k}={metrics['recallAtK']:.4f}  "
              f"NDCG@{k}={metrics['ndcgAtK']:.4f}  items={metrics['distinct_items_recommended']}")

    # --- Baselines ---------------------------------------------------
    top_global = [r["item_id"] for r in prior_counts.groupBy("item_id").agg(F.sum("purchase_count").alias("n"))
                  .orderBy(F.desc("n"), "item_id").limit(k).collect()]
    record("global_popularity",
           eval_users.withColumn("prediction", F.array(*[F.lit(i) for i in top_global])))

    w = Window.partitionBy("user_id").orderBy(F.desc("purchase_count"), "item_id")
    personal = (prior_counts.join(eval_users, "user_id")
                .withColumn("r", F.row_number().over(w)).filter(F.col("r") <= k)
                .groupBy("user_id").agg(F.sort_array(F.collect_list(F.struct("r", "item_id"))).alias("s"))
                .select("user_id", F.col("s.item_id").alias("prediction")))
    record("personal_popularity", personal)

    # --- Explicit ALS (same configuration as 03_als.py) ----------------
    t0 = time.perf_counter()
    explicit = ALS(userCol="user_id", itemCol="item_id", ratingCol="score", rank=10, maxIter=10,
                   regParam=0.1, nonnegative=True, coldStartStrategy="drop", seed=SEED).fit(prior_counts)
    record("explicit_als_r10", als_recs(explicit, eval_users, k), time.perf_counter() - t0,
           {"rank": 10, "reg_param": 0.1})

    # --- Implicit ALS ---------------------------------------------------
    for rank in ranks:
        t0 = time.perf_counter()
        implicit = ALS(userCol="user_id", itemCol="item_id", ratingCol="purchase_count", implicitPrefs=True,
                       alpha=alpha, rank=rank, maxIter=max_iter, regParam=reg, coldStartStrategy="drop",
                       seed=SEED).fit(prior_counts)
        record(f"implicit_als_r{rank}", als_recs(implicit, eval_users, k), time.perf_counter() - t0,
               {"rank": rank, "alpha": alpha, "reg_param": reg})

    with open(output_dir / "ranking_metrics.csv", "w") as f:
        cols = ["model", "k"] + METRICS + ["distinct_items_recommended", "fit_sec", "eval_sec"]
        f.write(",".join(cols) + "\n")
        for r in results:
            f.write(",".join("" if r.get(c) is None else str(r[c]) for c in cols) + "\n")

    write_json(output_dir / "ranking_metrics.json", {
        "task": "next-basket: train on eval_set=prior, predict products of each user's last (train) order",
        "k": k, "eval_users": n_eval, "prior_user_item_pairs": n_train_pairs, "seed": SEED,
        "results": results,
    })

    prior_counts.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
