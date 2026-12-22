"""
One plot style for every figure (05_plot_results.py, the walkthrough notebook).

The first two colours are the recitations' C0/C1; the other two extend them and
the four were checked as a categorical palette (lightness band, chroma, colour-
blind separation of neighbours, contrast on white). Colours follow the entity,
never its rank: CSV is always C1, Parquet always C0, and so on.
"""

import os
from pathlib import Path

import settings as S

C0, C1, C2, C3 = "#2a78d6", "#eb6834", "#2f9e72", "#8b5cc9"
PALETTE = [C0, C1, C2, C3]
GRAY = "#8a8a8a"
INK = "#333333"

# fixed colour per entity
COLORS = {
    "parquet": C0, "csv": C1,
    "fpgrowth": C2, "als": C0, "total": C1,
    "standalone": C0, "dataproc": C1, "local": C2,
    "pandas": C1, "spark": C0,
    "precisionAtK": C0, "recallAtK": C2, "ndcgAtK": C1,
}


def setup():
    """Headless backend, writable cache dir and the shared rcParams; returns pyplot."""
    mpl_dir = S.PROJECT_DIR / ".spark-work" / "mplconfig"
    try:
        mpl_dir.mkdir(parents=True, exist_ok=True)
        os.environ.setdefault("MPLCONFIGDIR", str(mpl_dir))
    except OSError:   # read-only checkout: matplotlib falls back to a temp dir
        pass
    import matplotlib
    if not os.environ.get("MPLBACKEND") and "ipykernel" not in __import__("sys").modules:
        matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from cycler import cycler

    plt.rcParams.update({
        "figure.dpi": 200, "savefig.bbox": "tight",
        "font.size": 10, "axes.titlesize": 11, "axes.labelsize": 10, "legend.fontsize": 8.5,
        "axes.prop_cycle": cycler(color=PALETTE),
        "axes.spines.top": False, "axes.spines.right": False,
        "axes.edgecolor": GRAY, "axes.labelcolor": INK, "xtick.color": INK, "ytick.color": INK,
        "axes.grid": True, "axes.grid.axis": "y", "grid.alpha": 0.25, "grid.linewidth": 0.6,
        "lines.linewidth": 2, "lines.markersize": 6,
        "legend.frameon": False,
    })
    return plt


def figure_dir(output_dir: Path = None) -> Path:
    d = (output_dir or S.OUTPUT_DIR) / "figures"
    d.mkdir(parents=True, exist_ok=True)
    return d
