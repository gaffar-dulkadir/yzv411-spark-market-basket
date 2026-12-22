"""
Step 9: Export every number used by the report and the slides.

Numbers typed by hand into the LaTeX report, the Beamer slides and
06_build_pptx.py drift from outputs/ after every re-run, so this script is
the single source of truth. It reads outputs/ and writes:

  report/generated/metrics.tex   - one \\newcommand per number (\\RmseOverall, ...)
  report/generated/tab_*.tex     - table bodies (\\input inside table environments)
  report/generated/metrics.json  - the same values for 06_build_pptx.py
  presentation/generated/        - a copy, so the Beamer deck compiles stand-alone
  report/figures, presentation/figures - refreshed copies of outputs/figures

Values that do not exist yet (e.g. before re-running the pipeline) render as a
red "??" in the PDF instead of silently showing stale numbers.

Pure Python (pandas only); run after steps 1-8:
    .venv/bin/python scripts/09_export_report_data.py
"""

import json
import os
import re
import shutil
from pathlib import Path

import pandas as pd

from bench_stats import load_benchmarks, load_stage_metrics, summarise_benchmarks

# LaTeX macro prefix per benchmark environment (macro names may only contain letters)
ENV_PREFIX = {"standalone": "", "dataproc": "Dp", "local": "Lc"}
WORDS = {1: "One", 2: "Two", 3: "Three", 4: "Four", 6: "Six", 8: "Eight"}

MISSING = None


# ----------------------------------------------------------------------
# formatting helpers (plain text; LaTeX escaping happens when writing)
# ----------------------------------------------------------------------
def fint(x):
    return None if x is None else f"{int(round(x)):,}"


def fnum(x, d=2):
    return None if x is None else f"{float(x):,.{d}f}"


def fmil(x, d=2):
    return None if x is None else f"{float(x) / 1e6:.{d}f}M"


def fpct(x, d=1):
    return None if x is None else f"{100 * float(x):.{d}f}%"


def fx(x, d=2):
    return None if x is None else f"{float(x):.{d}f}x"


def short_cpu(model):
    """'Intel(R) Core(TM) i5-1035G1 CPU @ 1.00GHz' -> 'Intel Core i5-1035G1'."""
    if not model:
        return None
    model = re.sub(r"\((R|TM|tm)\)", "", model)
    model = re.split(r"\s+CPU\s*@|\s+@\s+|\s+with\s+", model)[0]
    return re.sub(r"\s+", " ", model).strip()


def tex_escape(s: str) -> str:
    repl = {"\\": r"\textbackslash{}", "&": r"\&", "%": r"\%", "$": r"\$", "#": r"\#",
            "_": r"\_", "{": r"\{", "}": r"\}", "~": r"\textasciitilde{}", "^": r"\textasciicircum{}"}
    return "".join(repl.get(ch, ch) for ch in s)


def tex_value(v):
    if v is None:
        return r"\missing{}"
    return tex_escape(str(v)).replace("x", r"$\times$") if str(v).endswith("x") and _is_factor(v) else tex_escape(str(v))


def _is_factor(v):
    try:
        float(str(v)[:-1].replace(",", ""))
        return True
    except ValueError:
        return False


def load_json(path):
    return json.load(open(path)) if path.exists() else {}


def load_csv(path):
    return pd.read_csv(path) if path.exists() else None


def g(d, *keys, default=None):
    """Nested dict get that tolerates missing levels."""
    for k in keys:
        if not isinstance(d, dict) or k not in d or d[k] is None:
            return default
        d = d[k]
    return d


# ----------------------------------------------------------------------
# metric collection
# ----------------------------------------------------------------------
def collect(out: Path):
    etl = load_json(out / "etl_summary.json")
    fp = load_json(out / "fpgrowth_summary.json")
    als = load_json(out / "als_metrics.json")
    sn = load_json(out / "single_node_baseline.json")
    rk = load_json(out / "ranking_metrics.json")
    st = load_json(out / "spark_tuning.json")
    v = {}

    # --- dataset (legacy *_mb keys are the same MiB numbers) ---
    raw_mib = g(etl, "raw_csv_size_mib") or g(etl, "raw_csv_size_mb")
    v["RawCsvMiB"] = fnum(raw_mib, 1)
    v["RawCsvGiB"] = fnum(raw_mib / 1024, 2) if raw_mib else None
    v["InstacartCsvMiB"] = fnum(g(etl, "instacart_csv_size_mib") or g(etl, "instacart_csv_size_mb"), 1)
    v["AmazonCsvMiB"] = fnum(g(etl, "amazon_csv_size_mib") or g(etl, "amazon_csv_size_mb"), 1)
    v["InstacartOrders"] = fint(g(etl, "instacart_orders"))
    v["OrderProductRows"] = fint(g(etl, "instacart_order_products_total"))
    v["OrderProductRowsM"] = fmil(g(etl, "instacart_order_products_total"))
    v["UniqueProducts"] = fint(g(etl, "instacart_unique_products"))
    v["AmazonRows"] = fint(g(etl, "amazon_reviews_rows"))
    v["AmazonRowsM"] = fmil(g(etl, "amazon_reviews_rows"))
    v["AmazonDistinctUsers"] = fint(g(etl, "amazon_distinct_users"))
    v["AmazonDistinctItems"] = fint(g(etl, "amazon_distinct_items"))
    v["AmazonHashUserCollisions"] = fint(g(etl, "amazon_legacy_hash_user_collisions"))
    v["AmazonHashItemCollisions"] = fint(g(etl, "amazon_legacy_hash_item_collisions"))
    v["AmazonDupMerged"] = fint(g(etl, "amazon_duplicate_user_item_rows_merged"))
    v["AmazonRevPerUserMedian"] = fnum(g(etl, "amazon_reviews_per_user_p50"), 0)
    v["AmazonRevPerUserPninety"] = fnum(g(etl, "amazon_reviews_per_user_p90"), 0)
    v["AmazonShareLeTwo"] = fpct(g(etl, "amazon_share_users_le2_reviews"))
    v["ReorderViolations"] = fint(g(etl, "instacart_reorder_identity_violations"))
    unified = g(etl, "unified_als_rows")
    v["UnifiedRows"] = fint(unified)
    v["UnifiedRowsM"] = fmil(unified)
    for src, key in [("Instacart", "unified_instacart_rows"), ("Amazon", "unified_amazon_rows")]:
        n = g(etl, key)
        v[f"Unified{src}Rows"] = fint(n)
        v[f"Unified{src}Pct"] = fpct(n / unified) if n and unified else None

    # --- schema, bad records, sampling ---
    dq = g(etl, "data_quality", default={})
    v["SampleFraction"] = fnum(g(etl, "sample_fraction"), 2)
    v["CsvMode"] = g(etl, "csv_mode")
    v["InferSchemaSec"] = fnum(g(etl, "schema_inference_sec"), 2)
    v["DeclaredSchemaSec"] = fnum(g(etl, "declared_schema_sec"), 3)
    v["AmazonNullKeyRows"] = fint(g(dq, "amazon_reviews", "rows_with_null_key"))
    v["AmazonRatingOutOfRange"] = fint(g(dq, "amazon_reviews", "rows_rating_out_of_range"))
    v["OrderProductsNullKeyRows"] = fint(g(dq, "order_products", "rows_with_null_key"))
    v["OrdersNullKeyRows"] = fint(g(dq, "orders", "rows_with_null_key"))

    # --- partitioning ---
    v["NumHashPartitions"] = fint(g(etl, "num_hash_partitions"))
    v["HashSkew"] = fnum(g(etl, "hash_partition_skew_max_min_ratio"), 3)
    v["NumReadSplits"] = fint(g(etl, "num_read_splits"))
    v["ReadSplitSkew"] = fnum(g(etl, "read_split_skew_max_min_ratio"), 3)
    v["TopOnePctShare"] = fpct(g(etl, "top1pct_users_row_share"))
    v["MaxRowsUser"] = fint(g(etl, "max_rows_single_user"))

    # --- like-for-like format benchmark ---
    v["BenchRepeats"] = fint(g(etl, "bench_repeats"))
    v["FmtCsvMiB"] = fnum(g(etl, "format_csv_size_mib"), 1)
    v["FmtPqMiB"] = fnum(g(etl, "format_parquet_size_mib"), 1)
    v["FmtCompression"] = fx(g(etl, "format_compression_ratio"))
    v["FmtCountSpeedup"] = fx(g(etl, "format_count_speedup_x"))
    v["FmtAggSpeedup"] = fx(g(etl, "format_agg_speedup_x"))
    v["FmtCsvAggSec"] = fnum(g(etl, "format_csv_agg_median_sec"), 2)
    v["FmtPqAggSec"] = fnum(g(etl, "format_parquet_agg_median_sec"), 2)
    v["ProcessedPqMiB"] = fnum(g(etl, "processed_parquet_size_mib"), 1)
    v["PipelineReduction"] = fx(g(etl, "pipeline_size_reduction_x"))

    # --- FP-Growth ---
    v["TotalBaskets"] = fint(g(fp, "total_baskets"))
    v["TotalBasketsM"] = fmil(g(fp, "total_baskets"))
    main_sup = g(fp, "main_config", "min_support")
    main_conf = g(fp, "main_config", "min_confidence")
    v["MainMinSup"] = fnum(main_sup, 3)
    v["MainMinConf"] = fnum(main_conf, 2)
    exps = g(fp, "experiments", default=[])
    main_row = next((e for e in exps if e["min_support"] == main_sup and e["min_confidence"] == main_conf), None)
    v["MainItemsets"] = fint(g(main_row, "frequent_itemsets")) if main_row else None
    v["MainRules"] = fint(g(main_row, "association_rules")) if main_row else None
    v["MainFpSec"] = fnum(g(main_row, "runtime_sec"), 1) if main_row else None
    if exps:
        lo, hi = max(exps, key=lambda e: e["min_support"]), min(exps, key=lambda e: e["min_support"])
        v["SweepItemsetsLow"], v["SweepItemsetsHigh"] = fint(lo["frequent_itemsets"]), fint(hi["frequent_itemsets"])
        v["SweepSecLow"], v["SweepSecHigh"] = fnum(lo["runtime_sec"], 1), fnum(hi["runtime_sec"], 1)
    rules = load_csv(out / "association_rules.csv")
    if rules is not None and len(rules):
        rules = rules.sort_values("lift", ascending=False).reset_index(drop=True)
        for i, name in enumerate(["First", "Second"]):
            if i < len(rules):
                v[f"{name}RuleAnte"] = rules.loc[i, "antecedent_str"]
                v[f"{name}RuleCons"] = rules.loc[i, "consequent_str"]
                v[f"{name}RuleLift"] = fnum(rules.loc[i, "lift"], 2)
                v[f"{name}RuleConf"] = fpct(rules.loc[i, "confidence"])
        top_conf = rules.sort_values("confidence", ascending=False).iloc[0]
        v["TopConfRuleAnte"], v["TopConfRuleCons"] = top_conf["antecedent_str"], top_conf["consequent_str"]
        v["TopConfRuleConf"] = fpct(top_conf["confidence"])
    items = load_csv(out / "top_frequent_itemsets.csv")
    if items is not None and len(items):
        v["TopItemName"], v["TopItemSupport"] = items.loc[0, "items_str"], fpct(items.loc[0, "support"])
    rs = g(fp, "rule_stats", default={})
    v["RulesTotal"] = fint(g(rs, "rules_total"))
    v["RulesBananaCons"] = fint(g(rs, "rules_with_banana_consequent"))
    v["OrgAnteRules"] = fint(g(rs, "organic_antecedent_rules"))
    v["OrgOrgShare"] = fpct(g(rs, "organic_antecedent_organic_consequent_share"))
    v["NonOrgOrgShare"] = fpct(g(rs, "non_organic_antecedent_organic_consequent_share"))
    ho = g(fp, "holdout", default={})
    v["HoldoutBaskets"] = fint(g(ho, "holdout_baskets"))
    v["PriorRules"] = fint(g(ho, "prior_rules"))
    v["HoldoutLiftGtOne"] = fint(g(ho, "rules_holdout_lift_gt_1"))
    for k, key in [("MedTrainLift", "median_train_lift"), ("MedHoldoutLift", "median_holdout_lift")]:
        v[k] = fnum(g(ho, key), 2)
    for k, key in [("MedTrainConf", "median_train_confidence"), ("MedHoldoutConf", "median_holdout_confidence")]:
        v[k] = fpct(g(ho, key))
    al = g(fp, "aisle_level", default={})
    v["AisleMinSup"], v["AisleMinConf"] = fnum(g(al, "min_support"), 2), fnum(g(al, "min_confidence"), 2)
    v["AisleItemsets"], v["AisleRules"] = fint(g(al, "frequent_itemsets")), fint(g(al, "association_rules"))
    v["AisleMaxAnte"] = fint(g(al, "max_antecedent_size"))

    # --- explicit ALS ---
    v["AlsTrainRows"], v["AlsTestRows"] = fint(g(als, "train_rows")), fint(g(als, "test_rows"))
    v["AlsEvalRows"] = fint(g(als, "evaluated_test_rows"))
    v["AlsTrainSec"], v["AlsEvalSec"] = fnum(g(als, "train_sec"), 1), fnum(g(als, "eval_sec"), 1)
    v["RmseOverall"], v["MaeOverall"] = fnum(g(als, "overall_rmse"), 4), fnum(g(als, "overall_mae"), 4)
    v["RmseBaseOverall"] = fnum(g(als, "overall_baseline_rmse"), 4)
    for src, S in [("instacart", "Instacart"), ("amazon", "Amazon")]:
        v[f"Rmse{S}"] = fnum(g(als, "per_source", src, "model_rmse") or g(als, f"{src}_rmse"), 4)
        v[f"RmseBase{S}"] = fnum(g(als, "per_source", src, "baseline_rmse"), 4)
        v[f"Std{S}"] = fnum(g(als, "per_source", src, "target_std"), 3)
        v[f"ColdDrop{S}"] = fpct(g(als, "per_source", src, "cold_start_dropped_share"))
        v[f"RmseGain{S}"] = fnum(g(als, "per_source", src, "rmse_improvement_over_baseline_pct"), 1)
        v[f"RmseDefault{S}"] = fnum(g(als, "per_source", src, "default_rmse"), 4)
    tun = g(als, "tuning", default={})
    v["AlsTuneSampleFrac"] = fpct(g(tun, "sample_fraction"), 0)
    v["AlsTuneSampleRows"] = fint(g(tun, "sample_rows"))
    v["AlsTuneGridSize"] = fint(g(tun, "grid_size"))
    v["AlsTuneSec"] = fnum(g(tun, "tune_sec"), 1)
    v["AlsBestValRmse"] = fnum(g(tun, "best_validation_rmse"), 4)
    v["AlsBestRank"], v["AlsBestReg"] = fint(g(als, "rank")), fnum(g(als, "reg_param"), 2)
    v["AlsDefaultRank"], v["AlsDefaultReg"] = fint(g(als, "default_rank")), fnum(g(als, "default_reg_param"), 2)
    v["AlsMaxIter"] = fint(g(als, "max_iter"))
    v["RmseDefaultOverall"] = fnum(g(als, "overall_default_rmse"), 4)
    v["MinItemBuyers"] = fint(g(als, "min_item_buyers"))
    div = g(als, "recommendation_diversity", default={})
    unf = g(div, "unfiltered_candidates", default={})
    filt = next((d for k, d in div.items() if k.startswith("min_")), {})
    v["CovUsers"] = fint(g(unf, "users"))
    v["CovUnfDistinct"], v["CovUnfJaccard"] = fint(g(unf, "distinct_items_recommended")), fnum(g(unf, "mean_pairwise_jaccard"), 2)
    v["CovFiltDistinct"], v["CovFiltJaccard"] = fint(g(filt, "distinct_items_recommended")), fnum(g(filt, "mean_pairwise_jaccard"), 2)
    v["CovFiltEligible"] = fint(g(filt, "eligible_items"))

    # --- ranking ---
    v["RankK"] = fint(g(rk, "k"))
    v["RankEvalUsers"] = fint(g(rk, "eval_users"))
    v["ImplicitBestRank"] = fint(g(rk, "best_implicit", "rank"))
    v["ImplicitBestAlpha"] = fnum(g(rk, "best_implicit", "alpha"), 0)
    v["ImplicitBestReg"] = fnum(g(rk, "best_implicit", "reg_param"), 2)
    v["ImplicitBestValNdcg"] = fnum(g(rk, "best_implicit", "ndcgAtK"), 3)
    v["ImplicitGridSize"] = fint(len(g(rk, "tuning", default=[])) or None)
    rank_df = load_csv(out / "ranking_metrics.csv")
    if rank_df is not None:
        for prefix, S in [("global_popularity", "GlobalPop"), ("personal_popularity", "PersonalPop"),
                          ("explicit_als", "ExplicitAls"), ("implicit_als", "ImplicitAls")]:
            row = rank_df[rank_df["model"].str.startswith(prefix)]
            if len(row):
                best = row.sort_values("ndcgAtK", ascending=False).iloc[0]
                v[f"PK{S}"], v[f"Ndcg{S}"] = fnum(best["precisionAtK"], 3), fnum(best["ndcgAtK"], 3)

    # --- benchmarks: standalone macros keep their names, other environments get a prefix (Dp = Dataproc) ---
    bench = load_benchmarks(out)
    if bench is not None:
        for env, e in summarise_benchmarks(bench).groupby("env"):
            pre = ENV_PREFIX.get(env)
            if pre is None:
                continue
            v[f"{pre}BenchRuns"] = fint(e["n_runs"].min())
            for _, r in e.iterrows():
                w = WORDS.get(int(r["workers"]))
                if not w:
                    continue
                v[f"{pre}Total{w}"] = fnum(r["total_mean"], 1)
                for stage, S in [("total", "Total"), ("als", "Als"), ("fpgrowth", "Fp")]:
                    v[f"{pre}Speedup{S}{w}"] = fx(r[f"{stage}_speedup"])
                    v[f"{pre}Eff{S}{w}"] = fpct(r[f"{stage}_efficiency_pct"] / 100, 0)
                    kf = r[f"{stage}_karp_flatt"]
                    if not pd.isna(kf):  # undefined for the baseline worker count
                        v[f"{pre}Kf{S}{w}"] = fnum(kf, 2)
    stage = load_stage_metrics(out)
    if stage is not None:
        sm = stage.groupby(["env", "group", "workers"]).mean(numeric_only=True)
        for (env, grp, wk), r in sm.iterrows():
            pre, G, W = ENV_PREFIX.get(env), {"fpgrowth": "Fp", "als": "Als"}.get(grp), WORDS.get(int(wk))
            if pre is None or not G or not W:
                continue
            v[f"{pre}Shuffle{G}{W}"] = fnum(r["shuffle_read_mb"], 0)
            v[f"{pre}Fetch{G}{W}"] = fnum(r["fetch_wait_sec"], 1)
            v[f"{pre}Gc{G}{W}"] = fnum(r["gc_sec"], 1)

    # --- where the numbers were produced (run_environment.json, written by common.get_spark) ---
    env = load_json(out / "run_environment.json")
    main_env = next((e for k, e in env.items() if "02-FPGrowth" in k), None) or \
        next((e for k, e in env.items() if "Benchmark" not in k), {})
    bench_env = next((e for k, e in env.items() if k.startswith("YZV411-Benchmark-standalone")), {})
    for pre, e in [("Env", main_env), ("BenchEnv", bench_env)]:   # executor memory: Standalone only
        v[f"{pre}Cpu"] = short_cpu(g(e, "cpu_model"))
        v[f"{pre}Threads"] = fint(g(e, "host_logical_cpus"))
        v[f"{pre}MemGiB"] = fnum(g(e, "host_memory_gib"), 0)
        v[f"{pre}Os"] = g(e, "os")
        v[f"{pre}Docker"] = None if not e else ("inside Docker" if g(e, "in_docker") else "without containers")
        v[f"{pre}DriverMem"] = g(e, "driver_memory")
        v[f"{pre}ExecutorMem"] = g(e, "executor_memory")
        v[f"{pre}Parallelism"] = fint(g(e, "default_parallelism"))
        v[f"{pre}SparkVersion"] = g(e, "spark_version")
    v["EnvMode"] = {"local": "local[*]", "standalone": "Spark Standalone",
                    "dataproc": "Dataproc (YARN)"}.get(g(main_env, "run_mode"))
    if bench is not None and "total_cores" in bench.columns:
        sa = bench[bench["env"] == "standalone"]
        if len(sa):
            v["BenchCoresPerWorker"] = fint((sa["total_cores"] / sa["workers"]).median())

    # --- Spark configuration experiments (10) ---
    v["TuneCores"] = fint(g(st, "cores"))
    v["TuneRepeats"] = fint(g(st, "repeats"))
    for key, name in [("best_basket_groupby", "BestPartsBasket"), ("best_orders_join", "BestPartsJoin")]:
        v[name] = fint(g(st, key, "shuffle_partitions"))
        v[name + "Aqe"] = {"true": "on", "false": "off"}.get(str(g(st, key, "aqe")).lower())
        v[name + "Sec"] = fnum(g(st, key, "median_sec"), 2)
    v["DefaultPartsBasketSec"] = fnum(g(st, "default_200_aqe_on_basket_sec"), 2)
    v["DefaultPartsBasketNoAqeSec"] = fnum(g(st, "default_200_aqe_off_basket_sec"), 2)
    v["SortMergeJoinSec"], v["BroadcastJoinSec"] = fnum(g(st, "sort_merge_join_sec"), 2), fnum(g(st, "broadcast_join_sec"), 2)
    v["ToPandasRows"] = fint(g(st, "to_pandas_rows"))
    v["ToPandasNoArrowSec"], v["ToPandasArrowSec"] = fnum(g(st, "to_pandas_arrow_off_sec"), 2), fnum(g(st, "to_pandas_arrow_on_sec"), 2)
    v["DiskReadSec"], v["CachedReadSec"] = fnum(g(st, "disk_read_sec"), 2), fnum(g(st, "cached_read_sec"), 2)
    for a, b, name in [("sort_merge_join_sec", "broadcast_join_sec", "BroadcastSpeedup"),
                       ("to_pandas_arrow_off_sec", "to_pandas_arrow_on_sec", "ArrowSpeedup"),
                       ("disk_read_sec", "cached_read_sec", "CacheSpeedup")]:
        v[name] = fx(g(st, a) / g(st, b)) if g(st, a) and g(st, b) else None

    # --- single node: pandas vs Spark local[*] (08) ---
    v["SnRowsM"] = fmil(g(sn, "rows"))
    v["SnFrameMiB"] = fnum(g(sn, "pandas_frame_mib"), 0)
    v["SnPeakMiB"] = fnum(g(sn, "peak_rss_mib"), 0)
    v["SnLoadSec"] = fnum(g(sn, "load_csv_sec"), 1)
    v["SnTotalSec"] = fnum(g(sn, "single_node_total_sec"), 1)
    v["SnRules"] = fint(g(sn, "rules_found"))
    v["SnOneHotGiB"] = fnum(g(sn, "one_hot_matrix_bool_gib"), 0)
    v["SnLoadPyarrowSec"] = fnum(g(sn, "load_csv_pyarrow_sec"), 1)
    v["SnSparkParallelism"] = fint(g(sn, "spark_local_parallelism"))
    for c in g(sn, "comparison", default=[]):
        name = "".join(p.capitalize() for p in c["operation"].split("_"))
        v[f"SnPandas{name}Sec"] = fnum(c["pandas_sec"], 2)
        v[f"SnSpark{name}Sec"] = fnum(c["spark_local_sec"], 2)
    return v


# ----------------------------------------------------------------------
# tables (bodies only: the report keeps captions and column specs)
# ----------------------------------------------------------------------
def row(*cells):
    return " & ".join(tex_value(c) if not isinstance(c, _Raw) else str(c) for c in cells) + r" \\"


class _Raw(str):
    """Marks a cell that already contains LaTeX."""


def tables(out: Path, v: dict):
    t = {}
    fp = load_json(out / "fpgrowth_summary.json")
    main = g(fp, "main_config", default={})

    exps = g(fp, "experiments", default=[])
    lines = []
    for e in exps:
        cells = [fnum(e["min_support"], 3), fnum(e["min_confidence"], 2), fint(e["frequent_itemsets"]),
                 fint(e["association_rules"]), fnum(e["runtime_sec"], 1)]
        r = row(*cells)
        if e["min_support"] == main.get("min_support") and e["min_confidence"] == main.get("min_confidence"):
            r = row(*[_Raw(r"\textbf{" + tex_value(c) + "}") for c in cells])
        lines.append(r)
    t["tab_fp_exp"] = lines

    rules = load_csv(out / "association_rules.csv")
    t["tab_rules"] = [] if rules is None else [
        row(r.antecedent_str, r.consequent_str, fnum(r.support, 4), fnum(r.confidence, 3), fnum(r.lift, 2))
        for r in rules.sort_values("lift", ascending=False).head(10).itertuples()]

    hold = load_csv(out / "holdout_rule_eval.csv")
    t["tab_holdout"] = [] if hold is None else [
        row(r.antecedent_str, r.consequent_str, fnum(r.lift, 2), fnum(r.holdout_lift, 2),
            fnum(r.confidence, 3), fnum(r.holdout_confidence, 3))
        for r in hold.sort_values("lift", ascending=False).head(8).itertuples()]

    aisle = load_csv(out / "aisle_association_rules.csv")
    t["tab_aisle"] = [] if aisle is None else [
        row(r.antecedent_str, r.consequent_str, fnum(r.confidence, 3), fnum(r.lift, 2))
        for r in aisle.head(6).itertuples()]

    recs = load_csv(out / "sample_recommendations.csv")
    if recs is None:
        t["tab_recs"] = []
    else:
        has_act = "activity" in recs.columns
        lines, last = [], None
        for r in recs.itertuples():
            if last is not None and r.user_id != last:
                lines.append(r"\midrule")
            last = r.user_id
            user = f"{r.user_id} ({r.activity})" if has_act else str(r.user_id)
            lines.append(row(user, fint(r.rank), r.product_name, fnum(r.predicted_score, 3)))
        t["tab_recs"] = lines

    rk = load_csv(out / "ranking_metrics.csv")
    t["tab_ranking"] = [] if rk is None else [
        row(r.model, fnum(r.precisionAtK, 4), fnum(r.recallAtK, 4), fnum(r.ndcgAtK, 4),
            fnum(r.meanAveragePrecisionAtK, 4), fint(r.distinct_items_recommended))
        for r in rk.itertuples()]

    fmt = load_csv(out / "csv_vs_parquet_benchmark.csv")
    if fmt is None:
        t["tab_format"] = []
    else:
        lines = []
        for table, d in fmt[fmt["query"] == "aggregate"].groupby("table", sort=False):
            c, p = d[d["format"] == "csv"].iloc[0], d[d["format"] == "parquet"].iloc[0]
            lines.append(row(table, fnum(c.size_mib, 1), fnum(p.size_mib, 1), fx(c.size_mib / p.size_mib),
                             f"{c.median_sec:.2f} ± {c.stdev_sec:.2f}", f"{p.median_sec:.2f} ± {p.stdev_sec:.2f}",
                             fx(c.median_sec / p.median_sec)))
        t["tab_format"] = lines

    bench = load_benchmarks(out)
    t["tab_bench"], t["tab_bench_dataproc"] = [], []
    if bench is not None:
        s = summarise_benchmarks(bench)
        for env, key in [("standalone", "tab_bench"), ("dataproc", "tab_bench_dataproc")]:
            e = s[s["env"] == env]
            multi = len(e) and e["n_runs"].min() > 1
            pm = lambda m, sd: f"{m:.1f} ± {sd:.1f}" if multi else f"{m:.1f}"  # noqa: E731
            t[key] = [row(fint(r.workers), fint(r.total_cores), pm(r.fpgrowth_mean, r.fpgrowth_std),
                          pm(r.als_mean, r.als_std), pm(r.total_mean, r.total_std),
                          fx(r.fpgrowth_speedup), fx(r.als_speedup), fx(r.total_speedup),
                          "--" if pd.isna(r.total_karp_flatt) else fnum(r.fpgrowth_karp_flatt, 2),
                          "--" if pd.isna(r.total_karp_flatt) else fnum(r.als_karp_flatt, 2))
                      for r in e.itertuples()]

    stage = load_stage_metrics(out)
    if stage is None:
        t["tab_stage"] = []
    else:
        sm = stage[stage["group"].isin(["fpgrowth", "als"])].groupby(["env", "group", "workers"]).mean(numeric_only=True)
        t["tab_stage"] = [row(env, grp, fint(w), fnum(r.shuffle_read_mb, 0), fnum(r.fetch_wait_sec, 1),
                              fnum(r.gc_sec, 1), fnum(r.disk_spilled_mb, 0))
                          for (env, grp, w), r in sm.iterrows()]

    tun = load_csv(out / "als_tuning.csv")
    als = load_json(out / "als_metrics.json")
    t["tab_als_tuning"] = [] if tun is None else [
        (row(*[_Raw(r"\textbf{" + tex_value(c) + "}") for c in cells])
         if r.rank == g(als, "rank") and abs(r.reg_param - (g(als, "reg_param") or -1)) < 1e-9 else row(*cells))
        for r in tun.itertuples()
        for cells in [[fint(r.rank), fnum(r.reg_param, 2), fnum(r.validation_rmse, 4)]]]

    res = load_csv(out / "als_results.csv")
    t["tab_als_results"] = [] if res is None else [
        row(r.source, r.model, fnum(r.rmse, 4), fnum(r.mae, 4)) for r in res.itertuples()]

    rt = load_csv(out / "ranking_tuning.csv")
    t["tab_ranking_tuning"] = [] if rt is None else [
        row(fint(r.rank), fnum(r.alpha, 0), fnum(r.reg_param, 2), fnum(r.precisionAtK, 4), fnum(r.ndcgAtK, 4),
            fnum(r.fit_eval_sec, 1))
        for r in rt.itertuples()]

    sp = load_csv(out / "spark_tuning.csv")
    t["tab_spark_tuning"] = [] if sp is None else [
        row(r.experiment.replace("_", " "), r.setting, f"{r.median_sec:.2f} ± {r.stdev_sec:.2f}")
        for r in sp.itertuples()]

    sn = load_csv(out / "single_node_vs_spark.csv")
    t["tab_single_node"] = [] if sn is None else [
        row(r.operation.replace("_", " "), fnum(r.pandas_sec, 2),
            "--" if pd.isna(r.spark_local_sec) else fnum(r.spark_local_sec, 2))
        for r in sn.itertuples()]

    plans = []
    for step, f in [("01", "etl_summary.json"), ("02", "fpgrowth_summary.json"), ("03", "als_metrics.json"),
                    ("07", "ranking_metrics.json"), ("10", "spark_tuning.json")]:
        for name, pf in (g(load_json(out / f), "plans", default={}) or {}).items():
            if "shuffle_exchanges" not in pf:   # written by an older version of plan_facts
                continue
            plans.append(row(step, name.replace("_", " "), fint(pf["shuffle_exchanges"]),
                             fint(pf["broadcast_hash_joins"] + pf["broadcast_nested_loop_joins"]),
                             fint(pf["sort_merge_joins"]), "yes" if pf["partition_filters"] else "no"))
    t["tab_plans"] = plans
    return t


# ----------------------------------------------------------------------
# writers
# ----------------------------------------------------------------------
# Column count of each table body, so the "not generated yet" row spans exactly the table
TABLE_COLUMNS = {"tab_fp_exp": 5, "tab_rules": 5, "tab_holdout": 6, "tab_aisle": 4, "tab_recs": 4,
                 "tab_ranking": 6, "tab_format": 7, "tab_bench": 10, "tab_bench_dataproc": 10, "tab_stage": 7,
                 "tab_als_tuning": 3, "tab_als_results": 4, "tab_ranking_tuning": 6, "tab_spark_tuning": 3,
                 "tab_single_node": 3, "tab_plans": 6}

# capitalised names in the .tex files that are LaTeX commands, not pipeline values (only for the printout)
LATEX_COMMANDS = {"MakeLowercase", "IEEEPARstart", "IfFileExists", "LaTeX", "TeX", "Huge", "Large", "LARGE", "Rightarrow", "Leftarrow"}

PREAMBLE = r"""% AUTO-GENERATED by scripts/09_export_report_data.py - do not edit by hand.
\providecommand{\missing}{\textbf{\textcolor{red}{??}}}
"""


def macros_used(tex_dirs) -> set:
    """Capitalised macro names used in the .tex files (candidates for values that were never produced)."""
    names = set()
    for d in tex_dirs:
        for tex in Path(d).glob("*.tex"):
            # the lookbehind skips a LaTeX line break before a capital letter, e.g. \\Instacart
            names |= set(re.findall(r"(?<!\\)\\([A-Z][A-Za-z]+)", tex.read_text(encoding="utf-8")))
    return names


def run_flags(out: Path) -> dict:
    """Which optional experiments produced results; the .tex files branch on \\if<Name>."""
    bench = load_benchmarks(out)
    envs = set() if bench is None else set(bench["env"].dropna())
    return {"StandaloneBenchRun": "standalone" in envs, "DataprocRun": "dataproc" in envs}


def write_generated(target: Path, v: dict, t: dict, used: set = frozenset(), flags: dict = None):
    target.mkdir(parents=True, exist_ok=True)
    with open(target / "metrics.tex", "w", encoding="utf-8", newline="\n") as f:
        f.write(PREAMBLE)
        for name, on in (flags or {}).items():
            f.write(f"\\newif\\if{name}\\{name}{'true' if on else 'false'}\n")
        for k in sorted(v):
            f.write(f"\\newcommand{{\\{k}}}{{{tex_value(v[k])}}}\n")
        # Values of an environment or step that has not run yet (e.g. Dataproc) are not in v at all.
        # \providecommand defines them as ?? and leaves real LaTeX commands (\MakeLowercase, ...) alone.
        f.write("% used in the .tex files but not produced by the pipeline yet\n")
        for k in sorted(used - set(v)):
            f.write(f"\\providecommand{{\\{k}}}{{\\missing{{}}}}\n")
    for name, lines in t.items():
        n_cols = TABLE_COLUMNS.get(name, 1)
        body = "\n".join(lines) if lines else (
            rf"\multicolumn{{{n_cols}}}{{c}}{{\missing{{}} -- run the pipeline to generate this table}} \\")
        with open(target / f"{name}.tex", "w", encoding="utf-8", newline="\n") as f:
            f.write("% AUTO-GENERATED by scripts/09_export_report_data.py\n" + body + "\n")
    with open(target / "metrics.json", "w", encoding="utf-8") as f:
        json.dump(v, f, indent=2, ensure_ascii=False)


def main():
    base = Path(os.environ.get("PROJECT_DIR", Path(__file__).resolve().parent.parent))
    out = Path(os.environ.get("OUTPUT_DIR", base / "outputs"))
    report_dir = Path(os.environ.get("REPORT_DIR", base / "report"))
    pres_dir = Path(os.environ.get("PRESENTATION_DIR", base / "presentation"))

    v = collect(out)
    t = tables(out, v)
    used = macros_used([report_dir, pres_dir])
    flags = run_flags(out)
    for d in (report_dir, pres_dir):
        write_generated(d / "generated", v, t, used, flags)
        if (out / "figures").exists():
            (d / "figures").mkdir(parents=True, exist_ok=True)
            for fig in (out / "figures").glob("*.*"):
                shutil.copy2(fig, d / "figures" / fig.name)

    missing = sorted({k for k, val in v.items() if val is None} | (used - set(v) - LATEX_COMMANDS))
    empty = sorted(k for k, lines in t.items() if not lines)
    print(f"Exported {len(v)} values and {len(t)} tables to {report_dir / 'generated'} and {pres_dir / 'generated'}")
    print("  results present: " + ", ".join(f"{k}={'yes' if on else 'no'}" for k, on in flags.items()))
    if missing:
        print(f"  {len(missing)} values still missing (shown as ?? in the PDF): {', '.join(missing)}")
    if empty:
        print(f"  empty tables: {', '.join(empty)}")


if __name__ == "__main__":
    main()
