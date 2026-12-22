"""
Step 2: market basket analysis with Spark MLlib FP-Growth.

1. Sensitivity sweep over (minSupport, minConfidence) on all Instacart baskets.
2. Product-level association rules for the main configuration (saved as a model).
3. Holdout validation: rules are mined on the 'prior' orders only and checked on
   each user's last ('train') order, i.e. on baskets the model has never seen.
   The check runs inside Spark: the small rule table is broadcast to the baskets
   and built-in array functions test whether a basket contains a rule's items.
4. Aisle-level rules: product-level rules are dominated by bananas; aisles give
   more general, multi-item patterns.
5. Counted statistics behind the report's wording (banana share, organic affinity).
"""

import time

from pyspark.ml.fpm import FPGrowth
from pyspark.sql import functions as F

import settings as S
from common import finish, get_spark, output_path, plan_facts, require_inputs, save_plan, write_json

MAIN_CFG = (S.FP_MIN_SUPPORT, S.FP_MIN_CONFIDENCE)   # fixed up front, not selected from the sweep


def contains_all(items_col, basket_col):
    """True when every element of items_col is in basket_col (built-in, no Python UDF)."""
    return F.size(F.array_except(items_col, basket_col)) == 0


def holdout_eval(rules_df, holdout_baskets):
    """Support / confidence / lift of every rule measured on unseen baskets, computed in Spark."""
    n = holdout_baskets.count()
    # cache: the generated rule_id must be identical in both places it is used below
    rules = rules_df.withColumn("rule_id", F.monotonically_increasing_id()).cache()
    hits = (
        holdout_baskets.select(F.col("items").alias("basket"))
        .crossJoin(F.broadcast(rules.select("rule_id", "antecedent", "consequent")))  # rules are tiny
        .select("rule_id",
                contains_all("antecedent", "basket").cast("int").alias("has_a"),
                contains_all("consequent", "basket").cast("int").alias("has_b"))
        .groupBy("rule_id")
        .agg(F.sum("has_a").alias("n_a"), F.sum("has_b").alias("n_b"),
             F.sum(F.col("has_a") * F.col("has_b")).alias("n_ab"))
    )
    plan = save_plan(hits, "02_holdout_broadcast_join")
    result = (
        rules.join(hits, "rule_id")
        .withColumn("holdout_antecedent_baskets", F.col("n_a"))
        .withColumn("holdout_support", F.col("n_ab") / F.lit(n))
        .withColumn("holdout_confidence", F.when(F.col("n_a") > 0, F.col("n_ab") / F.col("n_a")))
        .withColumn("holdout_lift", F.when(F.col("n_b") > 0, F.col("holdout_confidence") / (F.col("n_b") / F.lit(n))))
        .orderBy(F.desc("lift"))
    )
    return result, n, plan


def main():
    op_uri = S.data_uri("parquet", "instacart_order_products")
    spark = get_spark("YZV411-02-FPGrowth")
    require_inputs(spark, [op_uri], "Run 01_etl_parquet.py first.")

    t0 = time.perf_counter()
    order_products = spark.read.parquet(op_uri)
    products = spark.read.parquet(S.data_uri("parquet", "instacart_products"))
    aisles = spark.read.parquet(S.data_uri("parquet", "instacart_aisles"))
    # Product names are only needed for the few rules we print, so a small dict on the driver is fine
    products_pdf = products.select("product_id", "product_name").toPandas()
    id_to_name = dict(zip(products_pdf["product_id"], products_pdf["product_name"]))

    baskets = (
        order_products.groupBy("order_id", "eval_set")
        .agg(F.collect_set("product_id").alias("items"))   # a set: FP-Growth rejects repeated items
        .cache()                                            # reused by every model below
    )
    basket_plan = save_plan(baskets, "02_basket_groupby")
    total_baskets = baskets.count()
    basket_prep_sec = time.perf_counter() - t0
    print(f"Baskets prepared: {total_baskets:,} in {basket_prep_sec:.2f}s")

    # ------------------------------------------------------------------
    # 1. Sensitivity sweep
    # ------------------------------------------------------------------
    experiment_rows = []
    main_model = None
    for min_sup, min_conf in S.FP_SWEEP:
        t_start = time.perf_counter()
        model = FPGrowth(itemsCol="items", minSupport=min_sup, minConfidence=min_conf).fit(baskets)
        freq_count = model.freqItemsets.count()
        rules_count = model.associationRules.count()
        elapsed = time.perf_counter() - t_start
        print(f"minSupport={min_sup:.3f}, minConfidence={min_conf:.2f} -> "
              f"itemsets={freq_count:,}, rules={rules_count:,}, {elapsed:.2f}s")
        experiment_rows.append({"min_support": min_sup, "min_confidence": min_conf,
                                "frequent_itemsets": freq_count, "association_rules": rules_count,
                                "runtime_sec": round(elapsed, 3)})
        if (min_sup, min_conf) == MAIN_CFG:
            main_model = model
    if main_model is None:   # main configuration not in the sweep: fit it once
        main_model = FPGrowth(itemsCol="items", minSupport=MAIN_CFG[0], minConfidence=MAIN_CFG[1]).fit(baskets)

    main_model.write().overwrite().save(S.data_uri("models", "fpgrowth_main"))
    main_freq_pdf = (main_model.freqItemsets
                     .withColumn("itemset_size", F.size("items"))
                     .withColumn("support", F.col("freq") / F.lit(total_baskets))
                     .orderBy(F.desc("freq")).limit(25).toPandas())
    main_rules_pdf = main_model.associationRules.orderBy(F.desc("lift"), F.desc("confidence")).toPandas()

    with open(output_path("fpgrowth_experiments.csv"), "w") as f:
        f.write("min_support,min_confidence,frequent_itemsets,association_rules,runtime_sec\n")
        for r in experiment_rows:
            f.write(f"{r['min_support']},{r['min_confidence']},{r['frequent_itemsets']},"
                    f"{r['association_rules']},{r['runtime_sec']}\n")

    def names_str(ids):
        return " + ".join(id_to_name.get(int(pid), str(pid)) for pid in ids)

    main_freq_pdf["items_str"] = main_freq_pdf["items"].apply(names_str)
    main_freq_pdf[["items_str", "itemset_size", "freq", "support"]].to_csv(
        output_path("top_frequent_itemsets.csv"), index=False)
    main_rules_pdf["antecedent_str"] = main_rules_pdf["antecedent"].apply(names_str)
    main_rules_pdf["consequent_str"] = main_rules_pdf["consequent"].apply(names_str)
    main_rules_pdf[["antecedent_str", "consequent_str", "support", "confidence", "lift"]].to_csv(
        output_path("association_rules.csv"), index=False)

    # ------------------------------------------------------------------
    # 2. Counted statistics behind qualitative claims
    # ------------------------------------------------------------------
    is_org = lambda s: "organic" in s.lower()  # noqa: E731
    org_ante = main_rules_pdf[main_rules_pdf["antecedent_str"].apply(is_org)]
    non_org_ante = main_rules_pdf[~main_rules_pdf["antecedent_str"].apply(is_org)]
    consequent_counts = main_rules_pdf["consequent_str"].value_counts()
    rule_stats = {
        "rules_total": int(len(main_rules_pdf)),
        "rules_single_item_antecedent": int((main_rules_pdf["antecedent"].apply(len) == 1).sum()),
        "rules_with_banana_consequent": int(main_rules_pdf["consequent_str"].str.contains("Banana").sum()),
        "most_common_consequent": consequent_counts.index[0] if len(consequent_counts) else None,
        "most_common_consequent_rules": int(consequent_counts.iloc[0]) if len(consequent_counts) else 0,
        "organic_antecedent_rules": int(len(org_ante)),
        "organic_antecedent_organic_consequent_share":
            round(float(org_ante["consequent_str"].apply(is_org).mean()), 4) if len(org_ante) else None,
        "non_organic_antecedent_rules": int(len(non_org_ante)),
        "non_organic_antecedent_organic_consequent_share":
            round(float(non_org_ante["consequent_str"].apply(is_org).mean()), 4) if len(non_org_ante) else None,
    }

    # ------------------------------------------------------------------
    # 3. Holdout validation: mine on 'prior', evaluate on 'train' (last) orders
    # ------------------------------------------------------------------
    print("\nHoldout validation: mining on prior orders, evaluating on last orders (in Spark)...")
    prior_model = FPGrowth(itemsCol="items", minSupport=MAIN_CFG[0], minConfidence=MAIN_CFG[1]).fit(
        baskets.filter(F.col("eval_set") == "prior"))
    hold_df, n_holdout, holdout_plan = holdout_eval(prior_model.associationRules,
                                                    baskets.filter(F.col("eval_set") == "train"))
    prior_rules = hold_df.toPandas()   # one row per rule: small
    prior_rules["antecedent_str"] = prior_rules["antecedent"].apply(names_str)
    prior_rules["consequent_str"] = prior_rules["consequent"].apply(names_str)
    prior_rules[["antecedent_str", "consequent_str", "support", "confidence", "lift",
                 "holdout_antecedent_baskets", "holdout_support", "holdout_confidence", "holdout_lift"]].to_csv(
        output_path("holdout_rule_eval.csv"), index=False)

    has_rules = len(prior_rules) > 0
    med = lambda col: round(float(prior_rules[col].median()), 3) if has_rules else None  # noqa: E731
    holdout_stats = {
        "holdout_baskets": n_holdout,
        "prior_rules": int(len(prior_rules)),
        "rules_holdout_lift_gt_1": int((prior_rules["holdout_lift"] > 1).sum()) if has_rules else 0,
        "median_train_lift": med("lift"),
        "median_holdout_lift": med("holdout_lift"),
        "median_train_confidence": med("confidence"),
        "median_holdout_confidence": med("holdout_confidence"),
    }
    print(f"  {holdout_stats}")

    # ------------------------------------------------------------------
    # 4. Aisle-level rules
    # ------------------------------------------------------------------
    print(f"\nAisle-level FP-Growth (minSupport={S.AISLE_MIN_SUPPORT}, minConfidence={S.AISLE_MIN_CONFIDENCE})...")
    aisle_names = dict(aisles.select("aisle_id", "aisle").toPandas().values.tolist())
    aisle_baskets = (
        order_products.join(F.broadcast(products.select("product_id", "aisle_id")), "product_id")  # 50k rows
        .groupBy("order_id").agg(F.collect_set("aisle_id").alias("items"))
    )
    aisle_plan = save_plan(aisle_baskets, "02_aisle_broadcast_join")
    t_start = time.perf_counter()
    aisle_model = FPGrowth(itemsCol="items", minSupport=S.AISLE_MIN_SUPPORT,
                           minConfidence=S.AISLE_MIN_CONFIDENCE).fit(aisle_baskets)
    aisle_rules = aisle_model.associationRules.orderBy(F.desc("lift")).limit(30).toPandas()
    aisle_itemsets = aisle_model.freqItemsets.count()
    aisle_rules_total = aisle_model.associationRules.count()
    aisle_sec = time.perf_counter() - t_start
    to_aisles = lambda ids: " + ".join(aisle_names.get(int(a), str(a)) for a in ids)  # noqa: E731
    aisle_rules["antecedent_str"] = aisle_rules["antecedent"].apply(to_aisles)
    aisle_rules["consequent_str"] = aisle_rules["consequent"].apply(to_aisles)
    aisle_rules[["antecedent_str", "consequent_str", "support", "confidence", "lift"]].to_csv(
        output_path("aisle_association_rules.csv"), index=False)

    summary = {
        "total_baskets": total_baskets,
        "basket_prep_sec": round(basket_prep_sec, 3),
        "main_config": {"min_support": MAIN_CFG[0], "min_confidence": MAIN_CFG[1]},
        "experiments": experiment_rows,
        "rule_stats": rule_stats,
        "holdout": holdout_stats,
        "aisle_level": {
            "min_support": S.AISLE_MIN_SUPPORT, "min_confidence": S.AISLE_MIN_CONFIDENCE,
            "frequent_itemsets": aisle_itemsets, "association_rules": aisle_rules_total,
            "max_antecedent_size": int(aisle_rules["antecedent"].apply(len).max()) if len(aisle_rules) else 0,
            "runtime_sec": round(aisle_sec, 3),
        },
        "plans": {"basket_groupby": plan_facts(basket_plan), "holdout_join": plan_facts(holdout_plan),
                  "aisle_join": plan_facts(aisle_plan)},
        "model_path": S.data_uri("models", "fpgrowth_main"),
    }
    write_json("fpgrowth_summary.json", summary)

    print("\nTop 10 product rules (by lift):")
    for _, row in main_rules_pdf.head(10).iterrows():
        print(f"  {row['antecedent_str']}  ==>  {row['consequent_str']} "
              f"(sup={row['support']:.4f}, conf={row['confidence']:.3f}, lift={row['lift']:.2f})")
    print("\nTop 5 aisle rules (by lift):")
    for _, row in aisle_rules.head(5).iterrows():
        print(f"  {row['antecedent_str']}  ==>  {row['consequent_str']} (lift={row['lift']:.2f})")

    finish(spark)


if __name__ == "__main__":
    main()
