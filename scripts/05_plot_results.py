"""
Step 5: report and presentation figures (matplotlib) from outputs/.

Every plot is optional: it is drawn only if its input exists, so the script also
works after a partial run (e.g. the smoke test, or before the Dataproc runs).
Benchmarks of all environments are read together (worker_benchmarks.csv for the
local Standalone cluster, worker_benchmarks_<env>.csv for the others) and
summarised per environment into worker_benchmarks_with_speedup.csv.
"""

import json

import numpy as np
import pandas as pd

import plot_style as P
import settings as S
from bench_stats import load_benchmarks, load_stage_metrics, summarise_benchmarks

plt = P.setup()
C = P.COLORS


def read_json(name):
    f = S.OUTPUT_DIR / name
    return json.loads(f.read_text()) if f.exists() else None


def read_csv(name):
    f = S.OUTPUT_DIR / name
    return pd.read_csv(f) if f.exists() else None


def save(fig, name):
    fig.tight_layout()
    fig.savefig(P.figure_dir() / name)
    plt.close(fig)


def log_ticks(ax, ticks):
    ax.set_xscale("log")
    ax.set_xticks(ticks)
    ax.get_xaxis().set_major_formatter(plt.FuncFormatter(lambda v, _: f"{v:g}"))
    ax.minorticks_off()


# ----------------------------------------------------------------------
# 01: storage format and partitioning
# ----------------------------------------------------------------------
def plot_csv_vs_parquet(etl):
    b = read_csv("csv_vs_parquet_benchmark.csv")
    if b is None or "format_compression_ratio" not in etl:
        return
    agg = b[b["query"] == "aggregate"]
    tables = list(dict.fromkeys(agg["table"]))
    x = np.arange(len(tables))
    fig, axes = plt.subplots(1, 2, figsize=(9.8, 3.9))
    for i, form in enumerate(["csv", "parquet"]):
        d = agg[agg["format"] == form].set_index("table").loc[tables]
        axes[0].bar(x + (i - 0.5) * 0.38, d["size_mib"], 0.36, color=C[form], label=form.upper())
        axes[1].bar(x + (i - 0.5) * 0.38, d["median_sec"], 0.36, yerr=d["stdev_sec"], capsize=3,
                    color=C[form], label=form.upper())
    for ax in axes:
        ax.set_xticks(x)
        ax.set_xticklabels([t.replace("order_products__", "op_") for t in tables], fontsize=8.5)
        ax.legend()
    axes[0].set_ylabel("Size (MiB)")
    axes[0].set_title(f"1:1 storage size ({etl['format_compression_ratio']}x smaller)")
    axes[1].set_ylabel(f"Median time (s), n={etl.get('bench_repeats', '?')}")
    axes[1].set_title(f"Same aggregate query ({etl['format_agg_speedup_x']}x faster)")
    save(fig, "csv_vs_parquet.png")


def plot_partitions(etl):
    part_df = read_csv("partition_distribution.csv")
    if part_df is None:
        return
    mean_rows = part_df["row_count"].mean()
    scale, unit = (1e6, "millions") if part_df["row_count"].max() > 1e6 else (1e3, "thousands")
    fig, ax = plt.subplots(figsize=(8.5, 3.6))
    ax.bar(part_df["partition_id"], part_df["row_count"] / scale, color=P.C0, width=0.8)
    ax.axhline(mean_rows / scale, color=P.INK, linestyle="--", linewidth=1.2, label=f"Mean ({mean_rows / scale:.2f})")
    ax.set_xlabel("Hash partition ID (repartition by user_id, measured before write)")
    ax.set_ylabel(f"Rows ({unit})")
    ax.set_title(f"Hash partition balance (max/min = {etl['hash_partition_skew_max_min_ratio']:.3f}; "
                 f"top-1% users hold {etl['top1pct_users_row_share']:.1%} of rows)", fontsize=10)
    ax.set_xticks(part_df["partition_id"])
    ax.set_ylim(0, part_df["row_count"].max() / scale * 1.25)
    ax.legend(loc="upper right")
    save(fig, "partition_balance.png")


# ----------------------------------------------------------------------
# 02: association rules
# ----------------------------------------------------------------------
def plot_rules():
    rules = read_csv("association_rules.csv")
    fp = read_json("fpgrowth_summary.json") or {}
    if rules is None or rules.empty:
        return
    rules = rules.sort_values("lift", ascending=False).head(10).iloc[::-1]
    labels = [f"{a} -> {c}" if len(f"{a} -> {c}") <= 48 else f"{a[:22]}.. -> {c[:20]}.."
              for a, c in zip(rules["antecedent_str"], rules["consequent_str"])]
    fig, ax = plt.subplots(figsize=(9.5, 4.6))
    bars = ax.barh(np.arange(len(labels)), rules["lift"], color=P.C0, height=0.65)
    ax.set_yticks(np.arange(len(labels)))
    ax.set_yticklabels(labels, fontsize=8.5)
    ax.set_xlabel("Lift")
    ax.grid(axis="x")
    ax.grid(axis="y", visible=False)
    ax.set_title(f"Top 10 association rules (FP-Growth, minSup={fp.get('min_support', S.FP_MIN_SUPPORT)}, "
                 f"minConf={fp.get('min_confidence', S.FP_MIN_CONFIDENCE)})")
    ax.set_xlim(0, rules["lift"].max() * 1.3)
    for bar, (_, r) in zip(bars, rules.iterrows()):
        ax.text(bar.get_width() + 0.05, bar.get_y() + bar.get_height() / 2,
                f"lift={r['lift']:.2f} | conf={r['confidence']:.2f}", va="center", fontsize=8, color=P.INK)
    save(fig, "fpgrowth_rules.png")


# ----------------------------------------------------------------------
# 03 / 07: model selection
# ----------------------------------------------------------------------
def plot_als_tuning():
    t, res = read_csv("als_tuning.csv"), read_csv("als_results.csv")
    if t is None or res is None:
        return
    fig, axes = plt.subplots(1, 2, figsize=(10.5, 3.9))
    best = t.loc[t["validation_rmse"].idxmin()]
    for i, (rank, g) in enumerate(t.groupby("rank")):
        g = g.sort_values("reg_param")
        axes[0].plot(g["reg_param"], g["validation_rmse"], marker="o", color=P.PALETTE[i % 4], label=f"rank={rank}")
    axes[0].scatter([best["reg_param"]], [best["validation_rmse"]], s=140, facecolors="none", edgecolors=P.INK,
                    linewidths=1.5, zorder=5, label="selected")
    log_ticks(axes[0], sorted(t["reg_param"].unique()))
    axes[0].set_xlabel("regParam")
    axes[0].set_ylabel("Validation RMSE")
    axes[0].set_title("TrainValidationSplit on a sample of train")
    axes[0].legend()

    sources = list(dict.fromkeys(res["source"]))
    models = list(dict.fromkeys(res["model"]))
    colors = [P.GRAY if m == "mean_baseline" else (P.C1 if "default" in m else P.C0) for m in models]
    w = 0.8 / len(models)
    x = np.arange(len(sources))
    for i, (m, col) in enumerate(zip(models, colors)):
        d = res[res["model"] == m].set_index("source").loc[sources]
        axes[1].bar(x + (i - (len(models) - 1) / 2) * w, d["rmse"], w * 0.92, color=col, label=m)
    axes[1].set_xticks(x)
    axes[1].set_xticklabels(sources)
    axes[1].set_ylabel("Test RMSE (lower is better)")
    axes[1].set_title("Same test pairs: baseline vs default vs tuned")
    axes[1].set_ylim(0, res["rmse"].max() * 1.35)   # room for the legend above the bars
    axes[1].legend(fontsize=7.5, loc="upper left", ncol=1)
    save(fig, "als_tuning.png")


def plot_ranking():
    r = read_csv("ranking_metrics.csv")
    if r is None:
        return
    k = int(r["k"].iloc[0])
    x = np.arange(len(r))
    fig, ax = plt.subplots(figsize=(9, 3.8))
    for i, col in enumerate(["precisionAtK", "recallAtK", "ndcgAtK"]):
        ax.bar(x + (i - 1) * 0.27, r[col], 0.25, color=C[col], label=col.replace("AtK", f"@{k}"))
    ax.set_xticks(x)
    ax.set_xticklabels(r["model"], rotation=12, fontsize=8.5)
    ax.set_ylabel("Score")
    ax.set_title(f"Next-basket ranking on the held-out last order (K={k})")
    ax.legend()
    save(fig, "ranking_metrics.png")


def plot_ranking_tuning():
    t = read_csv("ranking_tuning.csv")
    if t is None:
        return
    t = t.reset_index(drop=True)
    labels = [f"r={int(a)}\nα={b:g}\nλ={c:g}" for a, b, c in zip(t["rank"], t["alpha"], t["reg_param"])]
    best = t["ndcgAtK"].idxmax()
    fig, ax = plt.subplots(figsize=(max(6, 0.9 * len(t) + 2), 3.6))
    ax.bar(np.arange(len(t)), t["ndcgAtK"], 0.6, color=[P.C0 if i == best else P.GRAY for i in range(len(t))])
    ax.set_xticks(np.arange(len(t)))
    ax.set_xticklabels(labels, fontsize=8)
    ax.set_ylabel(f"Validation NDCG@{S.TOP_K}")
    ax.set_title("Implicit ALS grid, selected on the validation order (blue = chosen)")
    save(fig, "ranking_tuning.png")


# ----------------------------------------------------------------------
# 04: scalability
# ----------------------------------------------------------------------
def plot_speedup(summary):
    envs = list(summary["env"].unique())
    main_env = "standalone" if "standalone" in envs else envs[0]
    m = summary[summary["env"] == main_env].reset_index(drop=True)
    n_runs = int(m["n_runs"].min())
    fig, axes = plt.subplots(1, 3, figsize=(13, 4.0))

    x = np.arange(len(m))
    axes[0].bar(x, m["fpgrowth_mean"], 0.5, label="FP-Growth", color=C["fpgrowth"])
    axes[0].bar(x, m["als_mean"], 0.5, bottom=m["fpgrowth_mean"], label="ALS train + eval", color=C["als"])
    if n_runs > 1:
        axes[0].errorbar(x, m["total_mean"], yerr=m["total_std"], fmt="none", ecolor=P.INK, capsize=4)
    axes[0].set_xticks(x)
    axes[0].set_xticklabels([f"{w} worker{'s' if w > 1 else ''}\n({c} cores)"
                             for w, c in zip(m["workers"], m["total_cores"])])
    axes[0].set_ylabel("Time (s)" + (f", mean ± std of {n_runs} runs" if n_runs > 1 else ", single run"))
    axes[0].set_title(f"Execution time [{main_env}]")
    axes[0].set_ylim(0, (m["total_mean"] + m["total_std"]).max() * 1.3)
    axes[0].legend(loc="upper right", ncol=2)

    for env in envs:
        e = summary[summary["env"] == env]
        axes[1].plot(e["workers"], e["total_speedup"], marker="o", color=C.get(env, P.C3), label=env)
    w_all = np.sort(summary["workers"].unique())
    axes[1].plot(w_all, w_all / w_all.min(), linestyle="--", color=P.GRAY, label="ideal")
    axes[1].set_title("Total speed-up per environment")

    for stage, name, marker in [("total", "Total", "o"), ("als", "ALS", "s"), ("fpgrowth", "FP-Growth", "^")]:
        axes[2].plot(m["workers"], m[f"{stage}_speedup"], marker=marker, color=C[stage], label=name)
    axes[2].plot(m["workers"], m["workers"] / m["workers"].min(), linestyle="--", color=P.GRAY, label="ideal")
    axes[2].set_title(f"Speed-up by stage [{main_env}]")
    for ax in axes[1:]:
        ax.set_xticks(w_all)
        ax.set_xlabel("Workers")
        ax.set_ylabel("Speed-up ($T_1 / T_p$)")
        ax.legend(loc="upper left")
    save(fig, "speedup_benchmark.png")


def plot_stage_metrics():
    m = load_stage_metrics(S.OUTPUT_DIR)
    if m is None:
        return
    m = m[m["group"].isin(["fpgrowth", "als"])]
    if m.empty:
        return
    agg = m.groupby(["env", "group", "workers"]).agg(
        shuffle=("shuffle_read_mb", "mean"), fetch=("fetch_wait_sec", "mean"), gc=("gc_sec", "mean")).reset_index()
    fig, axes = plt.subplots(1, 3, figsize=(11, 3.4))
    styles = {env: ls for env, ls in zip(sorted(agg["env"].unique()), ["-", "--", ":"])}
    for ax, col, title in zip(axes, ["shuffle", "fetch", "gc"],
                              ["Shuffle read (MB)", "Shuffle fetch wait (s)", "JVM GC time (s)"]):
        for (env, group), d in agg.groupby(["env", "group"]):
            ax.plot(d["workers"], d[col], marker="o", color=C[group], linestyle=styles[env],
                    label=f"{group} [{env}]" if len(styles) > 1 else group)
        ax.set_title(title)
        ax.set_xlabel("Workers")
        ax.set_xticks(sorted(agg["workers"].unique()))
        ax.legend(fontsize=7.5)
    save(fig, "benchmark_stage_metrics.png")


# ----------------------------------------------------------------------
# 10 / 08: Spark configuration and single-machine comparison
# ----------------------------------------------------------------------
TUNING_PAIRS = [("product_join", "sort-merge (broadcast off)", "broadcast hint", "join strategy"),
                ("to_pandas", "arrow=false", "arrow=true", "toPandas (Arrow)"),
                ("reuse", "read Parquet every time", "cached in memory", "reuse (cache)")]


def plot_spark_tuning():
    t, meta = read_csv("spark_tuning.csv"), read_json("spark_tuning.json") or {}
    if t is None:
        return
    fig, axes = plt.subplots(1, 3, figsize=(13, 3.9))
    for ax, workload in zip(axes[:2], ["basket_groupby", "orders_join"]):
        for aqe, color in [("true", P.C0), ("false", P.C1)]:
            d = t[(t["experiment"] == workload) & (t["aqe"].astype(str).str.lower() == aqe)]
            d = d.sort_values("shuffle_partitions")
            ax.errorbar(d["shuffle_partitions"], d["median_sec"], yerr=d["stdev_sec"], marker="o", color=color,
                        capsize=3, label=f"AQE {'on' if aqe == 'true' else 'off'}")
        log_ticks(ax, sorted(t.loc[t["experiment"] == workload, "shuffle_partitions"].dropna().astype(int).unique()))
        ax.set_xlabel(f"spark.sql.shuffle.partitions ({meta.get('cores', '?')} cores)")
        ax.set_ylabel("Median time (s)")
        ax.set_title(workload.replace("_", " "))
        ax.legend()

    ax = axes[2]
    for i, (exp, before, after, _) in enumerate(TUNING_PAIRS):
        for j, (setting, color, label) in enumerate([(before, P.GRAY, "before"), (after, P.C0, "after")]):
            row = t[(t["experiment"] == exp) & (t["setting"] == setting)]
            if row.empty:
                continue
            ax.bar(i + (j - 0.5) * 0.38, float(row["median_sec"].iloc[0]), 0.36, color=color,
                   label=label if i == 0 else None)
    ax.set_xticks(np.arange(len(TUNING_PAIRS)))
    ax.set_xticklabels([p[3] for p in TUNING_PAIRS], fontsize=8.5)
    ax.set_ylabel("Median time (s)")
    ax.set_title("before: sort-merge / no Arrow / re-read\nafter: broadcast / Arrow / cache", fontsize=9.5)
    ax.set_ylim(0, ax.get_ylim()[1] * 1.25)
    ax.legend(loc="upper left")
    save(fig, "spark_tuning.png")


def plot_single_node():
    t, meta = read_csv("single_node_vs_spark.csv"), read_json("single_node_baseline.json") or {}
    if t is None:
        return
    x = np.arange(len(t))
    fig, ax = plt.subplots(figsize=(8.5, 3.7))
    ax.bar(x - 0.19, t["pandas_sec"], 0.36, yerr=t["pandas_std"].fillna(0), capsize=3,
           color=C["pandas"], label="pandas")
    if t["spark_local_sec"].notna().any():
        ax.bar(x + 0.19, t["spark_local_sec"], 0.36, yerr=t["spark_local_std"].fillna(0), capsize=3,
               color=C["spark"], label=f"Spark local[{meta.get('spark_local_parallelism', '*')}]")
    if meta.get("load_csv_pyarrow_sec") is not None:
        ax.scatter([-0.19], [meta["load_csv_pyarrow_sec"]], marker="D", s=40, color=P.INK, zorder=5,
                   label="pandas, pyarrow engine")
    ax.set_xticks(x)
    ax.set_xticklabels([o.replace("_", " ") for o in t["operation"]])
    ax.set_ylabel("Median time (s)")
    ax.set_title(f"Same operations on one machine ({meta.get('rows', 0):,} order lines)")
    ax.legend()
    save(fig, "single_node_vs_spark.png")


def main():
    etl = read_json("etl_summary.json") or {}
    if etl:
        plot_csv_vs_parquet(etl)
        plot_partitions(etl)
    plot_rules()
    plot_als_tuning()
    plot_ranking()
    plot_ranking_tuning()

    bench = load_benchmarks(S.OUTPUT_DIR)
    if bench is not None:
        summary = summarise_benchmarks(bench)
        summary.to_csv(S.OUTPUT_DIR / "worker_benchmarks_with_speedup.csv", index=False)
        plot_speedup(summary)
    plot_stage_metrics()
    plot_spark_tuning()
    plot_single_node()

    fig_dir = P.figure_dir()
    print("Figures in:", fig_dir)
    for p in sorted(fig_dir.glob("*.png")):
        print(f"  - {p.name} ({p.stat().st_size / 1024:.1f} KB)")


if __name__ == "__main__":
    main()
