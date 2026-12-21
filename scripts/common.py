"""
Shared helpers for all pipeline steps.

Every step script previously duplicated the same path resolution and
SparkSession configuration. Keeping it here guarantees that ETL, FP-Growth,
ALS and the benchmark run with identical settings (review finding m9).
"""

import json
import os
import statistics
import time
from pathlib import Path

from pyspark.sql import SparkSession


def get_paths():
    """Return (base_dir, data_dir, output_dir), honouring env overrides."""
    base_dir = Path(os.environ.get("PROJECT_DIR", Path(__file__).resolve().parent.parent))
    data_dir = Path(os.environ.get("DATA_DIR", base_dir / "data"))
    output_dir = Path(os.environ.get("OUTPUT_DIR", base_dir / "outputs"))
    output_dir.mkdir(parents=True, exist_ok=True)
    return base_dir, data_dir, output_dir


def spark_master() -> str:
    return os.environ.get("SPARK_MASTER", "spark://127.0.0.1:7077")


def get_spark(app_name: str, shuffle_partitions: int = 32, executor_memory: str | None = "1800m",
              extra_conf: dict | None = None) -> SparkSession:
    """
    Build the SparkSession used by every step.

    If SPARK_EVENT_LOG_DIR is set, Spark event logging is enabled so that
    stage-level shuffle / GC metrics can be analysed afterwards (review finding Ö4).
    Note: spark.driver.memory only takes effect when the driver JVM is started
    by this Python process (scripts/run_spark.sh). Under spark-submit pass
    --driver-memory instead (review finding Ö6).
    """
    builder = (
        SparkSession.builder
        .appName(app_name)
        .master(spark_master())
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.driver.memory", "3g")
    )
    if executor_memory:
        builder = builder.config("spark.executor.memory", executor_memory)

    event_dir = os.environ.get("SPARK_EVENT_LOG_DIR")
    if event_dir:
        Path(event_dir).mkdir(parents=True, exist_ok=True)
        builder = (
            builder
            .config("spark.eventLog.enabled", "true")
            .config("spark.eventLog.dir", Path(event_dir).resolve().as_uri())
        )

    for key, value in (extra_conf or {}).items():
        builder = builder.config(key, str(value))

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def timed_repeats(fn, repeats: int = 5, warmup: bool = True) -> dict:
    """
    Run fn() `repeats` times (after one discarded warm-up call) and return
    median / mean / stdev / min / max in seconds. Single measurements were
    one of the review findings (K2, Ö4).
    """
    if warmup:
        fn()
    runs = []
    for _ in range(repeats):
        t0 = time.perf_counter()
        fn()
        runs.append(time.perf_counter() - t0)
    return {
        "median_sec": round(statistics.median(runs), 4),
        "mean_sec": round(statistics.mean(runs), 4),
        "stdev_sec": round(statistics.stdev(runs), 4) if len(runs) > 1 else 0.0,
        "min_sec": round(min(runs), 4),
        "max_sec": round(max(runs), 4),
        "runs_sec": [round(r, 4) for r in runs],
    }


def dir_size_mib(path: Path) -> float:
    """Size of a file or directory in MiB (1024^2 bytes) - review finding m4."""
    if path.is_file():
        return path.stat().st_size / (1024 * 1024)
    total = sum(f.stat().st_size for f in path.rglob("*") if f.is_file())
    return total / (1024 * 1024)


def write_json(path: Path, payload: dict) -> None:
    with open(path, "w") as f:
        json.dump(payload, f, indent=2)


def max_min_ratio(counts) -> float:
    counts = list(counts)
    if not counts or min(counts) == 0:
        return float("inf") if counts else 0.0
    return max(counts) / min(counts)
