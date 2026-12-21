"""
Step 5: Generate report & presentation plots (matplotlib) from outputs/.

Works with both the new outputs (repeated benchmarks, like-for-like format
benchmark, hash-partition measurement, ranking metrics, event-log stage
metrics) and the legacy single-run outputs, labelling each plot with what was
actually measured (review findings K1, K2, Ö4).

Also writes outputs/worker_benchmarks_with_speedup.csv with mean/std per
worker count, per-stage speedups, efficiency and the Karp-Flatt metric.
"""

import json
import os
from pathlib import Path

_base_dir = Path(os.environ.get("PROJECT_DIR", Path(__file__).resolve().parent.parent))
_mpl_dir = _base_dir / ".spark-work" / "mplconfig"
_mpl_dir.mkdir(parents=True, exist_ok=True)
os.environ.setdefault("MPLCONFIGDIR", str(_mpl_dir))

import matplotlib  # noqa: E402

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

CSV_COLOR, PQ_COLOR = "#d95f02", "#1b9e77"
FP_COLOR, ALS_COLOR, TOTAL_COLOR = "#1b9e77", "#386cb0", "#d95f02"


def karp_flatt(speedup, p):
    """Experimentally determined serial fraction; NaN for p == 1."""
    with np.errstate(divide="ignore", invalid="ignore"):
        return np.where(p > 1, (1 / speedup - 1 / p) / (1 - 1 / p), np.nan)


def summarise_benchmarks(bench):
    if "rep" not in bench.columns:
        bench = bench.assign(rep=1)
    g = bench.groupby(["workers", "total_cores"])
    out = g.agg(n_runs=("rep", "count"),
                fpgrowth_mean=("fpgrowth_sec", "mean"), fpgrowth_std=("fpgrowth_sec", "std"),
                als_mean=("als_sec", "mean"), als_std=("als_sec", "std"),
                total_mean=("total_sec", "mean"), total_std=("total_sec", "std"),
                rmse_mean=("rmse", "mean")).reset_index().sort_values("workers")
    out = out.fillna({"fpgrowth_std": 0.0, "als_std": 0.0, "total_std": 0.0})
    base = out[out["workers"] == out["workers"].min()].iloc[0]
    p = (out["workers"] / base["workers"]).to_numpy(dtype=float)
    for stage in ["total", "als", "fpgrowth"]:
        s = base[f"{stage}_mean"] / out[f"{stage}_mean"]
        out[f"{stage}_speedup"] = s.round(4)
        out[f"{stage}_efficiency_pct"] = (100 * s / p).round(2)
        out[f"{stage}_karp_flatt"] = np.round(karp_flatt(s.to_numpy(), p), 4)
    return out


def plot_csv_vs_parquet(etl, output_dir, fig_dir):
    bench_file = output_dir / "csv_vs_parquet_benchmark.csv"
    fig, axes = plt.subplots(1, 2, figsize=(9.8, 3.9))
    if "format_compression_ratio" in etl and bench_file.exists():
        b = pd.read_csv(bench_file)
        agg = b[b["query"] == "aggregate"]
        tables = list(dict.fromkeys(agg["table"]))
        x = np.arange(len(tables))
        for i, (form, color) in enumerate([("csv", CSV_COLOR), ("parquet", PQ_COLOR)]):
            d = agg[agg["format"] == form].set_index("table").loc[tables]
            axes[0].bar(x + (i - 0.5) * 0.38, d["size_mib"], 0.38, color=color, label=form.upper())
            axes[1].bar(x + (i - 0.5) * 0.38, d["median_sec"], 0.38, yerr=d["stdev_sec"], capsize=3,
                        color=color, label=form.upper())
        for ax in axes:
            ax.set_xticks(x)
            ax.set_xticklabels([t.replace("order_products__", "op_") for t in tables], fontsize=8.5)
            ax.legend()
        axes[0].set_ylabel("Size (MiB)")
        axes[0].set_title(f"1:1 Storage Size ({etl['format_compression_ratio']}x smaller)")
        axes[1].set_ylabel(f"Median time (s), n={etl.get('bench_repeats', '?')}")
        axes[1].set_title(f"Same Aggregate Query ({etl['format_agg_speedup_x']}x faster)")
    else:  # legacy outputs: pipeline-level, not like-for-like
        formats = ["Raw CSV", "Processed Parquet"]
        sizes = [etl["raw_csv_size_mb"], etl["parquet_size_mb"]]
        times = [etl["csv_agg_scan_sec"], etl["parquet_agg_scan_sec"]]
        axes[0].bar(formats, sizes, color=[CSV_COLOR, PQ_COLOR], width=0.5)
        axes[0].set_ylabel("Size (MiB)")
        axes[0].set_title(f"Pipeline-level size ({etl['compression_ratio']}x, legacy)")
        axes[1].bar(formats, times, color=[CSV_COLOR, PQ_COLOR], width=0.5)
        axes[1].set_ylabel("Time (s), single run")
        axes[1].set_title(f"Different tables, single run ({etl['agg_speedup_x']}x, legacy)")
    fig.tight_layout()
    fig.savefig(fig_dir / "csv_vs_parquet.png", bbox_inches="tight")
    plt.close(fig)


def plot_partitions(etl, output_dir, fig_dir):
    part_df = pd.read_csv(output_dir / "partition_distribution.csv")
    mean_rows = part_df["row_count"].mean()
    if "hash_partition_skew_max_min_ratio" in etl:
        xlabel = "Hash partition ID (repartition by user_id, measured before write)"
        ratio = etl["hash_partition_skew_max_min_ratio"]
        title = f"Hash Partition Balance (max/min = {ratio:.3f}; top-1% users hold {etl['top1pct_users_row_share']:.1%} of rows)"
    else:
        xlabel = "Parquet read split ID (legacy measurement: byte-based splits, not hash partitions)"
        title = f"Read Split Balance (max/min = {etl['partition_skew_max_min_ratio']:.3f})"
    fig, ax = plt.subplots(figsize=(8.5, 3.6))
    ax.bar(part_df["partition_id"], part_df["row_count"] / 1e6, color="#386cb0", edgecolor="#1f3b64", linewidth=0.5)
    ax.axhline(mean_rows / 1e6, color="#e41a1c", linestyle="--", linewidth=1.5, label=f"Mean ({mean_rows / 1e6:.2f}M rows)")
    ax.set_xlabel(xlabel)
    ax.set_ylabel("Rows (millions)")
    ax.set_title(title, fontsize=10)
    ax.set_xticks(part_df["partition_id"])
    ax.set_ylim(0, (part_df["row_count"].max() / 1e6) * 1.25)
    ax.legend(loc="upper right")
    fig.tight_layout()
    fig.savefig(fig_dir / "partition_balance.png", bbox_inches="tight")
    plt.close(fig)


def plot_rules(output_dir, fig_dir):
    rules_df = pd.read_csv(output_dir / "association_rules.csv").sort_values("lift", ascending=False).head(10).iloc[::-1]
    labels = [f"{a} -> {c}" if len(f"{a} -> {c}") <= 48 else f"{a[:22]}.. -> {c[:20]}.."
              for a, c in zip(rules_df["antecedent_str"], rules_df["consequent_str"])]
    fig, ax = plt.subplots(figsize=(9.5, 4.6))
    bars = ax.barh(np.arange(len(labels)), rules_df["lift"], color="#7570b3", height=0.65)
    ax.set_yticks(np.arange(len(labels)))
    ax.set_yticklabels(labels, fontsize=8.5)
    ax.set_xlabel("Lift")
    ax.set_title("Top 10 Supermarket Association Rules (FP-Growth, minSup=0.005, minConf=0.20)")
    ax.set_xlim(0, rules_df["lift"].max() * 1.28)
    for bar, (_, r) in zip(bars, rules_df.iterrows()):
        ax.text(bar.get_width() + 0.08, bar.get_y() + bar.get_height() / 2,
                f"lift={r['lift']:.2f} | conf={r['confidence']:.2f}", va="center", fontsize=8)
    fig.tight_layout()
    fig.savefig(fig_dir / "fpgrowth_rules.png", bbox_inches="tight")
    plt.close(fig)


def plot_speedup(summary, fig_dir):
    n_runs = int(summary["n_runs"].min())
    fig, axes = plt.subplots(1, 2, figsize=(9.8, 4.0))
    x = np.arange(len(summary))
    labels = [f"{w} Worker{'s' if w > 1 else ''}\n({c} cores)" for w, c in zip(summary["workers"], summary["total_cores"])]
    axes[0].bar(x, summary["fpgrowth_mean"], 0.5, label="FP-Growth", color=FP_COLOR)
    axes[0].bar(x, summary["als_mean"], 0.5, bottom=summary["fpgrowth_mean"], label="ALS Train + Eval", color=ALS_COLOR)
    if n_runs > 1:
        axes[0].errorbar(x, summary["total_mean"], yerr=summary["total_std"], fmt="none", ecolor="black", capsize=4)
    axes[0].set_xticks(x)
    axes[0].set_xticklabels(labels)
    axes[0].set_ylabel("Execution time (s)" + (f", mean ± std of {n_runs} runs" if n_runs > 1 else ", single run"))
    axes[0].set_title("Pipeline Execution Time vs. Cluster Size")
    axes[0].set_ylim(0, (summary["total_mean"] + summary["total_std"]).max() * 1.2)
    axes[0].legend()
    for xi, tot in zip(x, summary["total_mean"]):
        axes[0].text(xi, tot * 1.04 + summary["total_std"].max(), f"{tot:.1f} s", ha="center", fontweight="bold")

    workers = summary["workers"].to_numpy()
    for stage, color, name, marker in [("total", TOTAL_COLOR, "Total", "o"), ("als", ALS_COLOR, "ALS", "s"),
                                       ("fpgrowth", FP_COLOR, "FP-Growth", "^")]:
        sp = summary[f"{stage}_speedup"].to_numpy()
        axes[1].plot(workers, sp, marker=marker, linewidth=2, color=color, label=f"{name} speed-up")
        axes[1].annotate(f"{sp[-1]:.2f}x", (workers[-1], sp[-1]), textcoords="offset points",
                         xytext=(8, -3), fontsize=8, color=color)
    axes[1].plot(workers, workers / workers.min(), linestyle="--", color="gray", label="Ideal linear")
    axes[1].set_xticks(workers)
    axes[1].set_xlabel("Number of Spark workers (2 cores each)")
    axes[1].set_ylabel("Speed-up ($T_1 / T_p$)")
    axes[1].set_title("Speed-up by Stage")
    axes[1].set_ylim(0.5, workers.max() / workers.min() + 0.5)
    axes[1].legend(loc="upper left", fontsize=8)
    fig.tight_layout()
    fig.savefig(fig_dir / "speedup_benchmark.png", bbox_inches="tight")
    plt.close(fig)


def plot_stage_metrics(output_dir, fig_dir):
    f = output_dir / "benchmark_stage_metrics.csv"
    if not f.exists():
        return False
    m = pd.read_csv(f)
    m = m[m["group"].isin(["fpgrowth", "als"])]
    agg = m.groupby(["group", "workers"]).agg(
        shuffle=("shuffle_read_mb", "mean"), fetch=("fetch_wait_sec", "mean"),
        gc=("gc_sec", "mean"), spill=("disk_spilled_mb", "mean")).reset_index()
    fig, axes = plt.subplots(1, 3, figsize=(11, 3.4))
    for ax, col, title in zip(axes, ["shuffle", "fetch", "gc"],
                              ["Shuffle read (MB)", "Shuffle fetch wait (s)", "JVM GC time (s)"]):
        for group, color in [("fpgrowth", FP_COLOR), ("als", ALS_COLOR)]:
            d = agg[agg["group"] == group]
            ax.plot(d["workers"], d[col], marker="o", color=color, label=group)
        ax.set_title(title)
        ax.set_xlabel("Workers")
        ax.set_xticks(sorted(agg["workers"].unique()))
        ax.legend(fontsize=8)
    fig.tight_layout()
    fig.savefig(fig_dir / "benchmark_stage_metrics.png", bbox_inches="tight")
    plt.close(fig)
    return True


def plot_ranking(output_dir, fig_dir):
    f = output_dir / "ranking_metrics.csv"
    if not f.exists():
        return False
    r = pd.read_csv(f)
    k = int(r["k"].iloc[0])
    x = np.arange(len(r))
    fig, ax = plt.subplots(figsize=(9, 3.8))
    for i, (col, color) in enumerate([("precisionAtK", "#386cb0"), ("recallAtK", "#1b9e77"), ("ndcgAtK", "#d95f02")]):
        ax.bar(x + (i - 1) * 0.27, r[col], 0.27, color=color, label=col.replace("AtK", f"@{k}"))
    ax.set_xticks(x)
    ax.set_xticklabels(r["model"], rotation=15, fontsize=8.5)
    ax.set_ylabel("Score")
    ax.set_title(f"Next-Basket Ranking Quality (train: prior orders, test: last order, K={k})")
    ax.legend()
    fig.tight_layout()
    fig.savefig(fig_dir / "ranking_metrics.png", bbox_inches="tight")
    plt.close(fig)
    return True


def main():
    output_dir = Path(os.environ.get("OUTPUT_DIR", _base_dir / "outputs"))
    fig_dir = output_dir / "figures"
    fig_dir.mkdir(parents=True, exist_ok=True)
    plt.rcParams.update({"font.size": 10, "axes.titlesize": 11, "axes.labelsize": 10,
                         "figure.dpi": 200, "axes.grid": True, "grid.alpha": 0.3})

    with open(output_dir / "etl_summary.json") as f:
        etl = json.load(f)

    plot_csv_vs_parquet(etl, output_dir, fig_dir)
    plot_partitions(etl, output_dir, fig_dir)
    plot_rules(output_dir, fig_dir)

    summary = summarise_benchmarks(pd.read_csv(output_dir / "worker_benchmarks.csv"))
    summary.to_csv(output_dir / "worker_benchmarks_with_speedup.csv", index=False)
    plot_speedup(summary, fig_dir)
    plot_stage_metrics(output_dir, fig_dir)
    plot_ranking(output_dir, fig_dir)

    print("Generated figures in:", fig_dir)
    for p in sorted(fig_dir.glob("*.png")):
        print(f"  - {p.name} ({p.stat().st_size / 1024:.1f} KB)")


if __name__ == "__main__":
    main()
