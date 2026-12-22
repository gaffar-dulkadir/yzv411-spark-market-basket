"""Benchmark aggregation shared by 05_plot_results.py and 09_export_report_data.py (pandas only)."""

import re
from pathlib import Path

import numpy as np
import pandas as pd


def karp_flatt(speedup, p):
    """Experimentally determined serial fraction e = (1/S - 1/p) / (1 - 1/p); NaN for p == 1."""
    speedup, p = np.asarray(speedup, dtype=float), np.asarray(p, dtype=float)
    with np.errstate(divide="ignore", invalid="ignore"):
        return np.where(p > 1, (1 / speedup - 1 / p) / (1 - 1 / p), np.nan)


def summarise_benchmarks(bench: pd.DataFrame) -> pd.DataFrame:
    """
    Mean/std per (environment, worker count) plus per-stage speedup, efficiency
    and Karp-Flatt metric, each relative to the smallest worker count of the
    same environment ('standalone' = one machine, 'dataproc' = separate VMs).
    """
    if "rep" not in bench.columns:  # old single-run file
        bench = bench.assign(rep=1)
    if "env" not in bench.columns:
        bench = bench.assign(env="standalone")
    parts = []
    for env, grp in bench.groupby("env", sort=True):
        out = (
            grp.groupby(["workers", "total_cores"])
            .agg(n_runs=("rep", "count"),
                 fpgrowth_mean=("fpgrowth_sec", "mean"), fpgrowth_std=("fpgrowth_sec", "std"),
                 als_mean=("als_sec", "mean"), als_std=("als_sec", "std"),
                 total_mean=("total_sec", "mean"), total_std=("total_sec", "std"),
                 rmse_mean=("rmse", "mean"))
            .reset_index().sort_values("workers").reset_index(drop=True)
            .fillna({"fpgrowth_std": 0.0, "als_std": 0.0, "total_std": 0.0})
        )
        base = out.iloc[0]
        p = (out["workers"] / base["workers"]).to_numpy(dtype=float)
        for stage in ["total", "als", "fpgrowth"]:
            s = (base[f"{stage}_mean"] / out[f"{stage}_mean"]).to_numpy(dtype=float)
            out[f"{stage}_speedup"] = np.round(s, 4)
            out[f"{stage}_efficiency_pct"] = np.round(100 * s / p, 2)
            out[f"{stage}_karp_flatt"] = np.round(karp_flatt(s, p), 4)
        parts.append(out.assign(env=env))
    result = pd.concat(parts, ignore_index=True)
    return result[["env"] + [c for c in result.columns if c != "env"]]


def _load_by_env(out: Path, prefix: str, skip=()) -> pd.DataFrame:
    """Concatenate <prefix>.csv (standalone) and <prefix>_<env>.csv files, adding the env column if missing."""
    frames = []
    for f in sorted(Path(out).glob(f"{prefix}*.csv")):
        if f.name in skip:
            continue
        df = pd.read_csv(f)
        if "env" not in df.columns or df["env"].isna().all():
            m = re.match(rf"{prefix}_(\w+)\.csv", f.name)
            df["env"] = m.group(1) if m else "standalone"
        frames.append(df)
    return pd.concat(frames, ignore_index=True) if frames else None


def load_benchmarks(out: Path) -> pd.DataFrame:
    """All worker_benchmarks*.csv files (one per environment), or None."""
    return _load_by_env(out, "worker_benchmarks", skip=("worker_benchmarks_with_speedup.csv",))


def load_stage_metrics(out: Path) -> pd.DataFrame:
    """All benchmark_stage_metrics*.csv files (one per environment), or None."""
    return _load_by_env(out, "benchmark_stage_metrics")
