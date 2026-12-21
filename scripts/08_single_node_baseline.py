"""
Step 8: Single-node (Pandas, no Spark) baseline - review finding Ö5.

The proposal promised a "single-node vs distributed" comparison and the report
claims Pandas cannot handle this workload. This script measures instead of
assuming:

  * load time and peak memory of the Instacart order-product rows in Pandas
    (compact int32 dtypes),
  * the memory a one-hot basket matrix would need (what FP-Growth libraries
    such as mlxtend expect as input) - computed, never allocated,
  * pair counting restricted to frequent items: an exact, single-node
    computation of the 1->1 association rules at the same minSupport as
    02_fpgrowth.py, which also cross-checks the Spark FP-Growth output.

Run with the project venv (no cluster needed):
    .venv/bin/python scripts/08_single_node_baseline.py
"""

import json
import os
import time
from pathlib import Path

import numpy as np
import pandas as pd

MIN_SUPPORT = float(os.environ.get("MIN_SUPPORT", "0.005"))
MIN_CONFIDENCE = float(os.environ.get("MIN_CONFIDENCE", "0.20"))


def peak_rss_mib():
    """Peak resident memory of this process in MiB (Linux/macOS), else None."""
    try:
        import resource
        import sys
        peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        return round(peak / 1024 if sys.platform != "darwin" else peak / (1024 * 1024), 1)
    except ImportError:
        return None


def main():
    base_dir = Path(os.environ.get("PROJECT_DIR", Path(__file__).resolve().parent.parent))
    data_dir = Path(os.environ.get("DATA_DIR", base_dir / "data"))
    output_dir = Path(os.environ.get("OUTPUT_DIR", base_dir / "outputs"))
    raw = data_dir / "raw" / "instacart"
    dtypes = {"order_id": "int32", "product_id": "int32", "add_to_cart_order": "int16", "reordered": "int8"}

    timings = {}
    t0 = time.perf_counter()
    op = pd.concat([
        pd.read_csv(raw / "order_products__prior.csv", dtype=dtypes),
        pd.read_csv(raw / "order_products__train.csv", dtype=dtypes),
    ], ignore_index=True)
    timings["load_csv_sec"] = time.perf_counter() - t0
    frame_mib = op.memory_usage(deep=True).sum() / (1024 * 1024)

    t0 = time.perf_counter()
    n_baskets = op["order_id"].nunique()
    item_counts = op.groupby("product_id")["order_id"].nunique()
    timings["basket_stats_sec"] = time.perf_counter() - t0
    n_items = int(item_counts.size)

    # Pair counting on frequent items only (exact 1->1 rules at MIN_SUPPORT)
    t0 = time.perf_counter()
    min_count = MIN_SUPPORT * n_baskets
    frequent = item_counts[item_counts >= min_count]
    sub = op.loc[op["product_id"].isin(frequent.index), ["order_id", "product_id"]].drop_duplicates()
    pairs = sub.merge(sub, on="order_id", suffixes=("_a", "_b"))
    pairs = pairs[pairs["product_id_a"] != pairs["product_id_b"]]
    pair_counts = pairs.groupby(["product_id_a", "product_id_b"]).size().rename("n_ab").reset_index()
    pair_counts = pair_counts[pair_counts["n_ab"] >= min_count]
    pair_counts["confidence"] = pair_counts["n_ab"] / pair_counts["product_id_a"].map(frequent)
    pair_counts["lift"] = pair_counts["confidence"] / (pair_counts["product_id_b"].map(frequent) / n_baskets)
    rules = pair_counts[pair_counts["confidence"] >= MIN_CONFIDENCE].sort_values("lift", ascending=False)
    timings["pair_rules_sec"] = time.perf_counter() - t0
    peak_pairs_rows = int(len(pairs))
    del pairs

    products = pd.read_csv(raw / "products.csv", usecols=["product_id", "product_name"])
    names = dict(zip(products["product_id"], products["product_name"]))
    top = rules.head(10).assign(
        antecedent=lambda d: d["product_id_a"].map(names),
        consequent=lambda d: d["product_id_b"].map(names),
    )[["antecedent", "consequent", "n_ab", "confidence", "lift"]]

    one_hot_bool_gib = n_baskets * n_items / 1024 ** 3        # 1 byte per cell (bool)
    one_hot_float_gib = n_baskets * n_items * 8 / 1024 ** 3   # float64, the default for many libraries

    summary = {
        "rows": int(len(op)),
        "baskets": int(n_baskets),
        "distinct_products": n_items,
        "pandas_frame_mib": round(frame_mib, 1),
        "peak_rss_mib": peak_rss_mib(),
        **{k: round(v, 2) for k, v in timings.items()},
        "single_node_total_sec": round(sum(timings.values()), 2),
        "frequent_items_at_min_support": int(frequent.size),
        "pair_join_rows": peak_pairs_rows,
        "rules_found": int(len(rules)),
        "one_hot_matrix_bool_gib": round(one_hot_bool_gib, 1),
        "one_hot_matrix_float64_gib": round(one_hot_float_gib, 1),
        "min_support": MIN_SUPPORT,
        "min_confidence": MIN_CONFIDENCE,
        "top_rules": top.round(4).to_dict(orient="records"),
    }
    output_dir.mkdir(parents=True, exist_ok=True)
    with open(output_dir / "single_node_baseline.json", "w") as f:
        json.dump(summary, f, indent=2, default=lambda o: o.item() if isinstance(o, np.generic) else str(o))

    print(json.dumps({k: v for k, v in summary.items() if k != "top_rules"}, indent=2))
    print(top.to_string(index=False))


if __name__ == "__main__":
    main()
