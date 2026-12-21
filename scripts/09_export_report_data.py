"""
Step 9: Export every number used by the report and the slides (review finding Ö10).

Numbers used to be typed by hand into the LaTeX report, the Beamer slides and
06_build_pptx.py, and had already drifted from outputs/ (e.g. 16.05 s vs
15.263 s). This script is the single source of truth. It reads outputs/ and writes:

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
import shutil
from pathlib import Path

import pandas as pd

from bench_stats import summarise_benchmarks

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

    # --- partitioning (K1) ---
    v["NumHashPartitions"] = fint(g(etl, "num_hash_partitions"))
    v["HashSkew"] = fnum(g(etl, "hash_partition_skew_max_min_ratio"), 3)
    v["NumReadSplits"] = fint(g(etl, "num_read_splits"))
    v["ReadSplitSkew"] = fnum(g(etl, "read_split_skew_max_min_ratio"), 3)
    v["TopOnePctShare"] = fpct(g(etl, "top1pct_users_row_share"))
    v["MaxRowsUser"] = fint(g(etl, "max_rows_single_user"))

    # --- like-for-like format benchmark (K2) ---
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

    # --- explicit ALS (K3a, m3, Ö1) ---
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
    v["MinItemBuyers"] = fint(g(als, "min_item_buyers"))
    div = g(als, "recommendation_diversity", default={})
    unf = g(div, "unfiltered_candidates", default={})
    filt = next((d for k, d in div.items() if k.startswith("min_")), {})
    v["CovUsers"] = fint(g(unf, "users"))
    v["CovUnfDistinct"], v["CovUnfJaccard"] = fint(g(unf, "distinct_items_recommended")), fnum(g(unf, "mean_pairwise_jaccard"), 2)
    v["CovFiltDistinct"], v["CovFiltJaccard"] = fint(g(filt, "distinct_items_recommended")), fnum(g(filt, "mean_pairwise_jaccard"), 2)
    v["CovFiltEligible"] = fint(g(filt, "eligible_items"))

    # --- ranking (K3b) ---
    v["RankK"] = fint(g(rk, "k"))
    v["RankEvalUsers"] = fint(g(rk, "eval_users"))
    rank_df = load_csv(out / "ranking_metrics.csv")
    if rank_df is not None:
        for prefix, S in [("global_popularity", "GlobalPop"), ("personal_popularity", "PersonalPop"),
                          ("explicit_als", "ExplicitAls"), ("implicit_als", "ImplicitAls")]:
            row = rank_df[rank_df["model"].str.startswith(prefix)]
            if len(row):
                best = row.sort_values("ndcgAtK", ascending=False).iloc[0]
                v[f"PK{S}"], v[f"Ndcg{S}"] = fnum(best["precisionAtK"], 3), fnum(best["ndcgAtK"], 3)

    # --- benchmarks (Ö4) ---
    bench = load_csv(out / "worker_benchmarks.csv")
    if bench is not None:
        s = summarise_benchmarks(bench)
        v["BenchRuns"] = fint(s["n_runs"].min())
        words = {1: "One", 2: "Two", 4: "Four", 8: "Eight"}
        for _, r in s.iterrows():
            w = words.get(int(r["workers"]))
            if not w:
                continue
            v[f"Total{w}"] = fnum(r["total_mean"], 1)
            for stage, S in [("total", "Total"), ("als", "Als"), ("fpgrowth", "Fp")]:
                v[f"Speedup{S}{w}"] = fx(r[f"{stage}_speedup"])
                v[f"Eff{S}{w}"] = fpct(r[f"{stage}_efficiency_pct"] / 100, 0)
                kf = r[f"{stage}_karp_flatt"]
                if not pd.isna(kf):  # undefined for the 1-worker baseline
                    v[f"Kf{S}{w}"] = fnum(kf, 2)
    stage = load_csv(out / "benchmark_stage_metrics.csv")
    if stage is not None:
        sm = stage.groupby(["group", "workers"]).mean(numeric_only=True)
        for grp, G in [("fpgrowth", "Fp"), ("als", "Als")]:
            for wk, W in [(1, "One"), (4, "Four")]:
                if (grp, wk) in sm.index:
                    v[f"Shuffle{G}{W}"] = fnum(sm.loc[(grp, wk), "shuffle_read_mb"], 0)
                    v[f"Fetch{G}{W}"] = fnum(sm.loc[(grp, wk), "fetch_wait_sec"], 1)
                    v[f"Gc{G}{W}"] = fnum(sm.loc[(grp, wk), "gc_sec"], 1)

    # --- single node (Ö5) ---
    v["SnRowsM"] = fmil(g(sn, "rows"))
    v["SnFrameMiB"] = fnum(g(sn, "pandas_frame_mib"), 0)
    v["SnPeakMiB"] = fnum(g(sn, "peak_rss_mib"), 0)
    v["SnLoadSec"] = fnum(g(sn, "load_csv_sec"), 1)
    v["SnTotalSec"] = fnum(g(sn, "single_node_total_sec"), 1)
    v["SnRules"] = fint(g(sn, "rules_found"))
    v["SnOneHotGiB"] = fnum(g(sn, "one_hot_matrix_bool_gib"), 0)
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

    bench = load_csv(out / "worker_benchmarks.csv")
    if bench is None:
        t["tab_bench"] = []
    else:
        s = summarise_benchmarks(bench)
        pm = lambda m, sd: f"{m:.1f} ± {sd:.1f}" if s["n_runs"].min() > 1 else f"{m:.1f}"  # noqa: E731
        t["tab_bench"] = [row(fint(r.workers), fint(r.total_cores), pm(r.fpgrowth_mean, r.fpgrowth_std),
                              pm(r.als_mean, r.als_std), pm(r.total_mean, r.total_std),
                              fx(r.fpgrowth_speedup), fx(r.als_speedup), fx(r.total_speedup),
                              "--" if pd.isna(r.total_karp_flatt) else fnum(r.fpgrowth_karp_flatt, 2),
                              "--" if pd.isna(r.total_karp_flatt) else fnum(r.als_karp_flatt, 2))
                          for r in s.itertuples()]

    stage = load_csv(out / "benchmark_stage_metrics.csv")
    if stage is None:
        t["tab_stage"] = []
    else:
        sm = stage[stage["group"].isin(["fpgrowth", "als"])].groupby(["group", "workers"]).mean(numeric_only=True)
        t["tab_stage"] = [row(grp, fint(w), fnum(r.shuffle_read_mb, 0), fnum(r.fetch_wait_sec, 1),
                              fnum(r.gc_sec, 1), fnum(r.disk_spilled_mb, 0))
                          for (grp, w), r in sm.iterrows()]
    return t


# ----------------------------------------------------------------------
# writers
# ----------------------------------------------------------------------
# Column count of each table body, so the "not generated yet" row spans exactly the table
TABLE_COLUMNS = {"tab_fp_exp": 5, "tab_rules": 5, "tab_holdout": 6, "tab_aisle": 4, "tab_recs": 4,
                 "tab_ranking": 6, "tab_format": 7, "tab_bench": 10, "tab_stage": 6}

PREAMBLE = r"""% AUTO-GENERATED by scripts/09_export_report_data.py - do not edit by hand.
\providecommand{\missing}{\textbf{\textcolor{red}{??}}}
"""


def write_generated(target: Path, v: dict, t: dict):
    target.mkdir(parents=True, exist_ok=True)
    with open(target / "metrics.tex", "w", encoding="utf-8", newline="\n") as f:
        f.write(PREAMBLE)
        for k in sorted(v):
            f.write(f"\\newcommand{{\\{k}}}{{{tex_value(v[k])}}}\n")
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
    for d in (report_dir, pres_dir):
        write_generated(d / "generated", v, t)
        if (out / "figures").exists():
            (d / "figures").mkdir(parents=True, exist_ok=True)
            for fig in (out / "figures").glob("*.*"):
                shutil.copy2(fig, d / "figures" / fig.name)

    missing = sorted(k for k, val in v.items() if val is None)
    empty = sorted(k for k, lines in t.items() if not lines)
    print(f"Exported {len(v)} values and {len(t)} tables to {report_dir / 'generated'} and {pres_dir / 'generated'}")
    if missing:
        print(f"  {len(missing)} values still missing (shown as ?? in the PDF): {', '.join(missing)}")
    if empty:
        print(f"  empty tables: {', '.join(empty)}")


if __name__ == "__main__":
    main()
