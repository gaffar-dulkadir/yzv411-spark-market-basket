"""
SETTINGS: the only file you need to edit.

Every value below can also be overridden with an environment variable of the
same name, e.g.  SAMPLE_FRACTION=0.05 ./scripts/run_spark.sh scripts/01_etl_parquet.py
so the same code runs on a laptop, on the local Standalone cluster and on
Google Cloud Dataproc without editing any script.
"""

import os
from pathlib import Path


def _env(name, default):
    value = os.environ.get(name)
    return default if value is None or value == "" else value


def env_str(name: str, default: str) -> str:
    return str(_env(name, default))


def env_int(name: str, default: int) -> int:
    return int(_env(name, default))


def env_float(name: str, default: float) -> float:
    return float(_env(name, default))


def env_list(name: str, default: list, cast=float) -> list:
    value = os.environ.get(name)
    return [cast(v) for v in value.split(",")] if value else list(default)


# ----------------------------------------------------------------------
# Where Spark runs
# ----------------------------------------------------------------------
RUN_MODE = env_str("RUN_MODE", "standalone")       # "standalone" | "local" | "dataproc"
SPARK_MASTER = env_str("SPARK_MASTER", "spark://127.0.0.1:7077")   # used only in "standalone" mode
DRIVER_MEMORY = env_str("DRIVER_MEMORY", "3g")     # only applied when Python starts the driver JVM
EXECUTOR_MEMORY = env_str("EXECUTOR_MEMORY", "1800m")              # Standalone workers have 2 GB each
SHUFFLE_PARTITIONS = env_int("SHUFFLE_PARTITIONS", 32)             # default 200 is too many for 4-8 cores
LOG_LEVEL = env_str("LOG_LEVEL", "WARN")

# ----------------------------------------------------------------------
# Where the data lives
# ----------------------------------------------------------------------
PROJECT_DIR = Path(env_str("PROJECT_DIR", str(Path(__file__).resolve().parent.parent)))
# DATA_DIR may be a local folder or a bucket such as gs://my-bucket/yzv411 (Dataproc)
DATA_DIR = env_str("DATA_DIR", str(PROJECT_DIR / "data"))
# Outputs (CSV/JSON/figures) are small and always written on the driver's local disk
OUTPUT_DIR = Path(env_str("OUTPUT_DIR", str(PROJECT_DIR / "outputs")))
CHECKPOINT_DIR = env_str(
    "CHECKPOINT_DIR",
    f"{DATA_DIR.rstrip('/')}/checkpoints" if "://" in DATA_DIR else str(PROJECT_DIR / ".spark-work" / "checkpoints"),
)

# ----------------------------------------------------------------------
# Data preparation (01)
# ----------------------------------------------------------------------
SEED = env_int("SEED", 42)
SAMPLE_FRACTION = env_float("SAMPLE_FRACTION", 1.0)   # e.g. 0.05 = 5% of the users, for a quick run
NUM_PARTITIONS = env_int("NUM_PARTITIONS", 16)        # hash partitions of repartition(N, "user_id")
CSV_MODE = env_str("CSV_MODE", "PERMISSIVE")          # PERMISSIVE | DROPMALFORMED | FAILFAST
BENCH_REPEATS = env_int("BENCH_REPEATS", 5)           # repeats of every timed query (after 1 warm-up)
AMAZON_ID_OFFSET = 10_000_000                          # Instacart IDs are < 300k, so the ranges never overlap

# ----------------------------------------------------------------------
# FP-Growth (02)
# ----------------------------------------------------------------------
FP_MIN_SUPPORT = env_float("FP_MIN_SUPPORT", 0.005)
FP_MIN_CONFIDENCE = env_float("FP_MIN_CONFIDENCE", 0.20)
FP_SWEEP = [(0.015, 0.20), (0.010, 0.20), (0.005, 0.20), (0.005, 0.30)]
AISLE_MIN_SUPPORT = env_float("AISLE_MIN_SUPPORT", 0.05)
AISLE_MIN_CONFIDENCE = env_float("AISLE_MIN_CONFIDENCE", 0.30)

# ----------------------------------------------------------------------
# Explicit ALS (03)
# ----------------------------------------------------------------------
ALS_RANK = env_int("ALS_RANK", 10)                    # starting point; 03 tunes rank and regParam
ALS_MAX_ITER = env_int("ALS_MAX_ITER", 10)
ALS_REG = env_float("ALS_REG", 0.1)
ALS_BLOCKS = env_int("ALS_BLOCKS", 16)                # numUserBlocks = numItemBlocks
ALS_RANK_GRID = env_list("ALS_RANK_GRID", [10, 32], int)
ALS_REG_GRID = env_list("ALS_REG_GRID", [0.05, 0.1, 0.3])
TUNE_SAMPLE_FRACTION = env_float("TUNE_SAMPLE_FRACTION", 0.1)   # "sample, then full fit" (Lecture 8)
TOP_N = env_int("TOP_N", 5)
MIN_ITEM_BUYERS = env_int("MIN_ITEM_BUYERS", 50)
COVERAGE_USERS = env_int("COVERAGE_USERS", 200)

# ----------------------------------------------------------------------
# Next-basket ranking (07)
# ----------------------------------------------------------------------
TOP_K = env_int("TOP_K", 10)
EVAL_USERS = env_int("EVAL_USERS", 20000)
IMPLICIT_RANK_GRID = env_list("IMPLICIT_RANK_GRID", [16, 32, 64], int)
IMPLICIT_ALPHA_GRID = env_list("IMPLICIT_ALPHA_GRID", [10.0, 40.0])
IMPLICIT_REG_GRID = env_list("IMPLICIT_REG_GRID", [0.1])
IMPLICIT_MAX_ITER = env_int("IMPLICIT_MAX_ITER", 10)

# ----------------------------------------------------------------------
# Benchmarks (04, 10)
# ----------------------------------------------------------------------
BENCH_FP_MIN_SUPPORT = env_float("BENCH_FP_MIN_SUPPORT", 0.010)
BENCH_ALS_MAX_ITER = env_int("BENCH_ALS_MAX_ITER", 5)
TUNING_REPEATS = env_int("TUNING_REPEATS", 3)


def data_uri(*parts: str) -> str:
    """Join DATA_DIR with sub-paths as a URI string (works for local folders and gs:// buckets)."""
    return "/".join([DATA_DIR.rstrip("/")] + [p.strip("/") for p in parts])


def as_dict() -> dict:
    """All upper-case settings, for logging them next to the results."""
    return {k: (str(v) if isinstance(v, Path) else v) for k, v in globals().items() if k.isupper()}
