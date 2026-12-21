"""
Step 2: Market Basket Analysis using Spark MLlib FP-Growth.

1. Sensitivity sweep over (minSupport, minConfidence) on all Instacart baskets.
2. Product-level association rules for the main configuration.
3. Holdout validation (review finding Ö9): rules are re-mined on the 'prior'
   orders only and checked on each user's last ('train') order, so we can tell
   whether a rule actually generalises to unseen baskets.
4. Aisle-level rules: product-level rules are dominated by bananas; mining on
   aisles gives more general, multi-item patterns.
5. Measured statistics behind qualitative claims (e.g. "organic affinity").
"""

import os
import time

from pyspark.ml.fpm import FPGrowth
from pyspark.sql import functions as F

from common import get_paths, get_spark, write_json

# Main configuration is fixed up front and reported as such; it is not chosen
# by a selection criterion, so it is not called "best" (review finding m2).
MAIN_CFG = (0.005, 0.20)
SWEEP_CFGS = [(0.015, 0.20), (0.010, 0.20), (0.005, 0.20), (0.005, 0.30)]


def contains_all(basket: set, items) -> bool:
    return all(i in basket for i in items)


def holdout_metrics(rules_pdf, holdout_baskets):
    """Support/confidence/lift of each rule measured on unseen baskets."""
    n = len(holdout_baskets)
    rows = []
    for _, r in rules_pdf.iterrows():
        ante, cons = list(r["antecedent"]), list(r["consequent"])
        n_a = n_b = n_ab = 0
        for b in holdout_baskets:
            has_a, has_b = contains_all(b, ante), contains_all(b, cons)
            n_a += has_a
            n_b += has_b
            n_ab += has_a and has_b
        conf = n_ab / n_a if n_a else float("nan")
        base = n_b / n
        rows.append({
            "holdout_antecedent_baskets": n_a,
            "holdout_support": n_ab / n,
            "holdout_confidence": conf,
            "holdout_lift": conf / base if n_a and base else float("nan"),
        })
    return rows


def main():
    _, data_dir, output_dir = get_paths()
    parquet_dir = data_dir / "parquet"
    aisle_min_sup = float(os.environ.get("AISLE_MIN_SUPPORT", "0.05"))
    aisle_min_conf = float(os.environ.get("AISLE_MIN_CONFIDENCE", "0.30"))

    spark = get_spark("YZV411-FPGrowth-Market-Basket")

    print("=" * 65)
    print("Loading Instacart Parquet data and building baskets (product_id)...")
    print("=" * 65)

    t0 = time.perf_counter()
    order_products = spark.read.parquet(str(parquet_dir / "instacart_order_products"))
    products = spark.read.parquet(str(parquet_dir / "instacart_products"))
    aisles = spark.read.parquet(str(parquet_dir / "instacart_aisles"))
    products_pdf = products.select("product_id", "product_name").toPandas()
    id_to_name = dict(zip(products_pdf["product_id"], products_pdf["product_name"]))

    baskets = (
        order_products
        .groupBy("order_id", "eval_set")
        .agg(F.collect_set("product_id").alias("items"))
        .cache()
    )
    total_baskets = baskets.count()
    basket_prep_sec = time.perf_counter() - t0
    print(f"Total shopping baskets prepared: {total_baskets:,} in {basket_prep_sec:.2f}s")

    # ------------------------------------------------------------------
    # 1. Sensitivity sweep (unchanged methodology, kept for comparability)
    # ------------------------------------------------------------------
    experiment_rows = []
    main_freq_pdf = main_rules_pdf = None
    for min_sup, min_conf in SWEEP_CFGS:
        t_start = time.perf_counter()
        model = FPGrowth(itemsCol="items", minSupport=min_sup, minConfidence=min_conf).fit(baskets)
        freq_count = model.freqItemsets.count()
        rules_count = model.associationRules.count()
        elapsed = time.perf_counter() - t_start
        print(f"minSupport={min_sup:.3f}, minConfidence={min_conf:.2f} -> "
              f"freqItemsets={freq_count:,}, rules={rules_count:,}, time={elapsed:.2f}s")
        experiment_rows.append({
            "min_support": min_sup, "min_confidence": min_conf,
            "frequent_itemsets": freq_count, "association_rules": rules_count,
            "runtime_sec": round(elapsed, 3),
        })
        if (min_sup, min_conf) == MAIN_CFG:
            main_freq_pdf = (
                model.freqItemsets
                .withColumn("itemset_size", F.size("items"))
                .withColumn("support", F.col("freq") / F.lit(total_baskets))
                .orderBy(F.desc("freq")).limit(25).toPandas()
            )
            main_rules_pdf = model.associationRules.orderBy(F.desc("lift"), F.desc("confidence")).toPandas()

    with open(output_dir / "fpgrowth_experiments.csv", "w") as f:
        f.write("min_support,min_confidence,frequent_itemsets,association_rules,runtime_sec\n")
        for r in experiment_rows:
            f.write(f"{r['min_support']},{r['min_confidence']},{r['frequent_itemsets']},"
                    f"{r['association_rules']},{r['runtime_sec']}\n")

    def names_str(ids):
        return " + ".join(id_to_name.get(int(pid), str(pid)) for pid in ids)

    main_freq_pdf["items_str"] = main_freq_pdf["items"].apply(names_str)
    main_freq_pdf[["items_str", "itemset_size", "freq", "support"]].to_csv(
        output_dir / "top_frequent_itemsets.csv", index=False)

    main_rules_pdf["antecedent_str"] = main_rules_pdf["antecedent"].apply(names_str)
    main_rules_pdf["consequent_str"] = main_rules_pdf["consequent"].apply(names_str)
    main_rules_pdf[["antecedent_str", "consequent_str", "support", "confidence", "lift"]].to_csv(
        output_dir / "association_rules.csv", index=False)

    # ------------------------------------------------------------------
    # 2. Statistics behind qualitative claims (finding Ö9 / report wording)
    # ------------------------------------------------------------------
    is_org = lambda s: "organic" in s.lower()  # noqa: E731
    org_ante = main_rules_pdf[main_rules_pdf["antecedent_str"].apply(is_org)]
    non_org_ante = main_rules_pdf[~main_rules_pdf["antecedent_str"].apply(is_org)]
    consequent_counts = main_rules_pdf["consequent_str"].value_counts()
    banana_rules = int(main_rules_pdf["consequent_str"].str.contains("Banana").sum())
    rule_stats = {
        "rules_total": int(len(main_rules_pdf)),
        "rules_single_item_antecedent": int((main_rules_pdf["antecedent"].apply(len) == 1).sum()),
        "rules_with_banana_consequent": banana_rules,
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
    print("\nHoldout validation: mining on prior orders, evaluating on last orders...")
    prior_baskets = baskets.filter(F.col("eval_set") == "prior")
    holdout_pdf = baskets.filter(F.col("eval_set") == "train").select("items").toPandas()
    holdout_sets = [set(int(x) for x in items) for items in holdout_pdf["items"]]

    prior_model = FPGrowth(itemsCol="items", minSupport=MAIN_CFG[0], minConfidence=MAIN_CFG[1]).fit(prior_baskets)
    prior_rules = prior_model.associationRules.orderBy(F.desc("lift")).toPandas()
    hold = holdout_metrics(prior_rules, holdout_sets)
    for col in hold[0].keys() if hold else []:
        prior_rules[col] = [h[col] for h in hold]
    prior_rules["antecedent_str"] = prior_rules["antecedent"].apply(names_str)
    prior_rules["consequent_str"] = prior_rules["consequent"].apply(names_str)
    prior_rules[["antecedent_str", "consequent_str", "support", "confidence", "lift",
                 "holdout_antecedent_baskets", "holdout_support", "holdout_confidence", "holdout_lift"]].to_csv(
        output_dir / "holdout_rule_eval.csv", index=False)

    holdout_stats = {
        "holdout_baskets": len(holdout_sets),
        "prior_rules": int(len(prior_rules)),
        "rules_holdout_lift_gt_1": int((prior_rules["holdout_lift"] > 1).sum()) if hold else 0,
        "median_train_lift": round(float(prior_rules["lift"].median()), 3) if hold else None,
        "median_holdout_lift": round(float(prior_rules["holdout_lift"].median()), 3) if hold else None,
        "median_train_confidence": round(float(prior_rules["confidence"].median()), 3) if hold else None,
        "median_holdout_confidence": round(float(prior_rules["holdout_confidence"].median()), 3) if hold else None,
    }
    print(f"  {holdout_stats}")

    # ------------------------------------------------------------------
    # 4. Aisle-level rules
    # ------------------------------------------------------------------
    print(f"\nAisle-level FP-Growth (minSupport={aisle_min_sup}, minConfidence={aisle_min_conf})...")
    aisle_names = dict(aisles.select("aisle_id", "aisle").toPandas().values.tolist())
    aisle_baskets = (
        order_products.join(products.select("product_id", "aisle_id"), "product_id")
        .groupBy("order_id").agg(F.collect_set("aisle_id").alias("items"))
    )
    t_start = time.perf_counter()
    aisle_model = FPGrowth(itemsCol="items", minSupport=aisle_min_sup, minConfidence=aisle_min_conf).fit(aisle_baskets)
    aisle_rules = aisle_model.associationRules.orderBy(F.desc("lift")).limit(30).toPandas()
    aisle_itemsets = aisle_model.freqItemsets.count()
    aisle_rules_total = aisle_model.associationRules.count()
    aisle_sec = time.perf_counter() - t_start
    to_aisles = lambda ids: " + ".join(aisle_names.get(int(a), str(a)) for a in ids)  # noqa: E731
    aisle_rules["antecedent_str"] = aisle_rules["antecedent"].apply(to_aisles)
    aisle_rules["consequent_str"] = aisle_rules["consequent"].apply(to_aisles)
    aisle_rules[["antecedent_str", "consequent_str", "support", "confidence", "lift"]].to_csv(
        output_dir / "aisle_association_rules.csv", index=False)

    summary = {
        "total_baskets": total_baskets,
        "basket_prep_sec": round(basket_prep_sec, 3),
        "main_config": {"min_support": MAIN_CFG[0], "min_confidence": MAIN_CFG[1]},
        "experiments": experiment_rows,
        "rule_stats": rule_stats,
        "holdout": holdout_stats,
        "aisle_level": {
            "min_support": aisle_min_sup, "min_confidence": aisle_min_conf,
            "frequent_itemsets": aisle_itemsets, "association_rules": aisle_rules_total,
            "max_antecedent_size": int(aisle_rules["antecedent"].apply(len).max()) if len(aisle_rules) else 0,
            "runtime_sec": round(aisle_sec, 3),
        },
    }
    write_json(output_dir / "fpgrowth_summary.json", summary)

    print("\nTop 10 product rules (by lift):")
    for _, row in main_rules_pdf.head(10).iterrows():
        print(f"  {row['antecedent_str']}  ==>  {row['consequent_str']} "
              f"(sup={row['support']:.4f}, conf={row['confidence']:.3f}, lift={row['lift']:.2f})")
    print("\nTop 5 aisle rules (by lift):")
    for _, row in aisle_rules.head(5).iterrows():
        print(f"  {row['antecedent_str']}  ==>  {row['consequent_str']} (lift={row['lift']:.2f})")

    baskets.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
