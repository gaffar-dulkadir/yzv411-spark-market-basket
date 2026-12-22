"""
Step 8: the same operations on ONE machine with pandas and with Spark (local[*]).

Recitation 4 (§10) runs identical operations in pandas and Spark on the same
data and asks "why is pandas faster here?". This step does the same on the
Instacart order lines, on the same machine, with the same timing method
(1 warm-up + SINGLE_NODE_REPEATS runs, median):

  1. load the order lines          (pandas: default C parser and pyarrow engine)
  2. count baskets
  3. baskets per product
  4. exact 1 -> 1 association rules among frequent products (pair counting)

It also reports the memory of the pandas frame and the size a one-hot basket
matrix would need (the input format of single-machine FP-Growth libraries such
as mlxtend) - computed, never allocated.

Run with the project venv; no cluster is needed (Spark runs as local[*]):
    ./scripts/run_spark.sh scripts/08_single_node_baseline.py
Set WITH_SPARK=0 to run only the pandas side.
"""

import json
import time

import numpy as np
import pandas as pd

import settings as S

MIN_SUPPORT = S.FP_MIN_SUPPORT
MIN_CONFIDENCE = S.FP_MIN_CONFIDENCE
REPEATS = S.env_int("SINGLE_NODE_REPEATS", 3)
WITH_SPARK = S.env_int("WITH_SPARK", 1) == 1
DTYPES = {"order_id": "int32", "product_id": "int32", "add_to_cart_order": "int16", "reordered": "int8"}


def timed(fn, repeats=REPEATS, warmup=True):
    if warmup:
        fn()
    runs = []
    for _ in range(repeats):
        t0 = time.perf_counter()
        fn()
        runs.append(time.perf_counter() - t0)
    return float(np.median(runs)), float(np.std(runs))


def peak_rss_mib():
    """Peak resident memory of this Python process in MiB (Linux/macOS), else None."""
    try:
        import resource
        import sys
        peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        return round(peak / 1024 if sys.platform != "darwin" else peak / (1024 * 1024), 1)
    except ImportError:
        return None


# ----------------------------------------------------------------------
# pandas
# ----------------------------------------------------------------------
def pandas_load(raw, engine=None):
    kw = {"dtype": DTYPES}
    if engine:
        kw["engine"] = engine
    return pd.concat([pd.read_csv(f"{raw}/order_products__prior.csv", **kw),
                      pd.read_csv(f"{raw}/order_products__train.csv", **kw)], ignore_index=True)


def pandas_pair_rules(op, n_baskets):
    min_count = MIN_SUPPORT * n_baskets
    item_counts = op.groupby("product_id")["order_id"].nunique()
    frequent = item_counts[item_counts >= min_count]
    sub = op.loc[op["product_id"].isin(frequent.index), ["order_id", "product_id"]].drop_duplicates()
    pairs = sub.merge(sub, on="order_id", suffixes=("_a", "_b"))
    pairs = pairs[pairs["product_id_a"] != pairs["product_id_b"]]
    pc = pairs.groupby(["product_id_a", "product_id_b"]).size().rename("n_ab").reset_index()
    pc = pc[pc["n_ab"] >= min_count]
    pc["confidence"] = pc["n_ab"] / pc["product_id_a"].map(frequent)
    pc["lift"] = pc["confidence"] / (pc["product_id_b"].map(frequent) / n_baskets)
    return pc[pc["confidence"] >= MIN_CONFIDENCE].sort_values("lift", ascending=False), int(len(pairs)), frequent


# ----------------------------------------------------------------------
# Spark local[*]
# ----------------------------------------------------------------------
def spark_side(raw, n_baskets_expected):
    from pyspark.sql import functions as F
    from common import get_spark

    S.RUN_MODE = "local"   # same machine as pandas
    spark = get_spark("YZV411-08-Single-Node-Spark")
    schema = "order_id INT, product_id INT, add_to_cart_order INT, reordered INT"

    def load():
        return (spark.read.csv(f"{raw}/order_products__prior.csv", header=True, schema=schema)
                .unionByName(spark.read.csv(f"{raw}/order_products__train.csv", header=True, schema=schema)))

    out = {"load_csv": timed(lambda: load().count())}
    op = load().cache()
    op.count()
    out["count_baskets"] = timed(lambda: op.select(F.countDistinct("order_id")).collect())
    out["baskets_per_product"] = timed(lambda: op.groupBy("product_id").agg(F.countDistinct("order_id")).collect())

    def rules():
        min_count = MIN_SUPPORT * n_baskets_expected
        item_counts = op.groupBy("product_id").agg(F.countDistinct("order_id").alias("n"))
        frequent = item_counts.filter(F.col("n") >= min_count)
        sub = op.join(F.broadcast(frequent.select("product_id")), "product_id").select("order_id", "product_id").distinct()
        a, b = sub.alias("a"), sub.alias("b")
        pc = (a.join(b, "order_id").filter(F.col("a.product_id") != F.col("b.product_id"))
              .groupBy(F.col("a.product_id").alias("pa"), F.col("b.product_id").alias("pb")).count()
              .filter(F.col("count") >= min_count)
              .join(frequent.withColumnRenamed("product_id", "pa"), "pa")
              .withColumn("confidence", F.col("count") / F.col("n"))
              .filter(F.col("confidence") >= MIN_CONFIDENCE))
        return pc.count()

    out["pair_rules"] = timed(rules)
    out["spark_rules_found"] = rules()
    out["parallelism"] = spark.sparkContext.defaultParallelism
    op.unpersist()
    spark.stop()
    return out


def main():
    raw = f"{S.DATA_DIR.rstrip('/')}/raw/instacart"
    if "://" in raw:
        raise SystemExit("08 compares single-machine tools: point DATA_DIR at a local folder.")

    # 1. load (once per engine: reading 33M rows three times only to warm up would dominate the runtime)
    t0 = time.perf_counter()
    op = pandas_load(raw)
    load_c = time.perf_counter() - t0
    load_arrow = None
    try:
        t0 = time.perf_counter()
        pandas_load(raw, engine="pyarrow")
        load_arrow = time.perf_counter() - t0
    except (ImportError, ValueError) as exc:
        print(f"pyarrow engine not available: {exc}")
    frame_mib = op.memory_usage(deep=True).sum() / (1024 * 1024)

    n_baskets = op["order_id"].nunique()
    pandas_times = {
        "load_csv": (load_c, 0.0),
        "count_baskets": timed(lambda: op["order_id"].nunique()),
        "baskets_per_product": timed(lambda: op.groupby("product_id")["order_id"].nunique()),
        "pair_rules": timed(lambda: pandas_pair_rules(op, n_baskets)),
    }
    rules, pair_rows, frequent = pandas_pair_rules(op, n_baskets)
    n_items = int(op["product_id"].nunique())
    rows_total = int(len(op))

    products = pd.read_csv(f"{raw}/products.csv", usecols=["product_id", "product_name"])
    names = dict(zip(products["product_id"], products["product_name"]))
    top = rules.head(10).assign(antecedent=lambda d: d["product_id_a"].map(names),
                                consequent=lambda d: d["product_id_b"].map(names))[
        ["antecedent", "consequent", "n_ab", "confidence", "lift"]]
    peak = peak_rss_mib()
    del op

    spark_times = spark_side(raw, n_baskets) if WITH_SPARK else {}

    comparison = []
    for name in ["load_csv", "count_baskets", "baskets_per_product", "pair_rules"]:
        p_med, p_std = pandas_times[name]
        s_med, s_std = spark_times.get(name, (None, None))
        comparison.append({"operation": name, "pandas_sec": round(p_med, 3), "pandas_std": round(p_std, 3),
                           "spark_local_sec": round(s_med, 3) if s_med is not None else None,
                           "spark_local_std": round(s_std, 3) if s_std is not None else None})
    S.OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(comparison).to_csv(S.OUTPUT_DIR / "single_node_vs_spark.csv", index=False)

    summary = {
        "rows": rows_total,
        "baskets": int(n_baskets),
        "distinct_products": n_items,
        "pandas_frame_mib": round(frame_mib, 1),
        "peak_rss_mib": peak,
        "load_csv_sec": round(load_c, 2),
        "load_csv_pyarrow_sec": round(load_arrow, 2) if load_arrow is not None else None,
        "basket_stats_sec": round(pandas_times["baskets_per_product"][0], 2),
        "pair_rules_sec": round(pandas_times["pair_rules"][0], 2),
        "single_node_total_sec": round(sum(v[0] for v in pandas_times.values()), 2),
        "frequent_items_at_min_support": int(frequent.size),
        "pair_join_rows": pair_rows,
        "rules_found": int(len(rules)),
        "spark_rules_found": spark_times.get("spark_rules_found"),
        "spark_local_parallelism": spark_times.get("parallelism"),
        "one_hot_matrix_bool_gib": round(n_baskets * n_items / 1024 ** 3, 1),
        "one_hot_matrix_float64_gib": round(n_baskets * n_items * 8 / 1024 ** 3, 1),
        "min_support": MIN_SUPPORT,
        "min_confidence": MIN_CONFIDENCE,
        "repeats": REPEATS,
        "comparison": comparison,
        "top_rules": top.round(4).to_dict(orient="records"),
    }
    with open(S.OUTPUT_DIR / "single_node_baseline.json", "w") as f:
        json.dump(summary, f, indent=2, default=lambda o: o.item() if isinstance(o, np.generic) else str(o))

    print(pd.DataFrame(comparison).to_string(index=False))
    print(top.to_string(index=False))


if __name__ == "__main__":
    main()
