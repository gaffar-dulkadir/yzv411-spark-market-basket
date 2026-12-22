"""
Shared helpers for all pipeline steps: one SparkSession configuration, input
checks, file-system helpers that work for local folders and gs:// buckets,
query-plan capture and repeated timing.
"""

from __future__ import annotations

import json
import os
import re
import shutil
import statistics
import subprocess
import time
from pathlib import Path

from pyspark.sql import SparkSession

import settings as S


# ----------------------------------------------------------------------
# Start-up checks and the SparkSession
# ----------------------------------------------------------------------
def preflight_java() -> None:
    """Stop early with a readable message if Spark cannot find Java (local runs only)."""
    if S.RUN_MODE == "dataproc":
        return
    java_home = os.environ.get("JAVA_HOME")
    java = str(Path(java_home) / "bin" / "java") if java_home and (Path(java_home) / "bin").exists() else shutil.which("java")
    out = subprocess.run([java, "-version"], capture_output=True, text=True) if java else None
    line = next((l for l in ((out.stderr + out.stdout) if out else "").splitlines() if "version" in l), None)
    if not line:
        raise SystemExit("Java was not found. Run ./scripts/00_setup.sh (installs JDK 17 into .jdk/) "
                         "and start scripts through ./scripts/run_spark.sh, which sets JAVA_HOME.")


def get_spark(app_name: str, shuffle_partitions: int | None = None, extra_conf: dict | None = None,
              quiet: bool = False) -> SparkSession:
    """
    Build the SparkSession used by every step and print what it runs on.

    - RUN_MODE=standalone: connect to the local Standalone cluster (scripts/cluster.sh)
    - RUN_MODE=local:      local[*], every core of this machine, no cluster needed
    - RUN_MODE=dataproc:   spark-submit on Dataproc decides the master (YARN)
    """
    preflight_java()
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions or S.SHUFFLE_PARTITIONS))
        # Arrow makes toPandas() much faster (Recitation 3 §4.2, Recitation 4)
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .config("spark.ui.showConsoleProgress", "false")
    )
    if S.RUN_MODE == "local":
        builder = builder.master("local[*]").config("spark.driver.memory", S.DRIVER_MEMORY)
    elif S.RUN_MODE == "standalone":
        builder = (builder.master(S.SPARK_MASTER)
                   .config("spark.driver.memory", S.DRIVER_MEMORY)
                   .config("spark.executor.memory", S.EXECUTOR_MEMORY))

    event_dir = S.env_str("SPARK_EVENT_LOG_DIR", "")
    if event_dir:
        if "://" not in event_dir:
            Path(event_dir).mkdir(parents=True, exist_ok=True)
            event_dir = Path(event_dir).resolve().as_uri()
        builder = builder.config("spark.eventLog.enabled", "true").config("spark.eventLog.dir", event_dir)

    for key, value in (extra_conf or {}).items():
        builder = builder.config(key, str(value))

    spark = builder.getOrCreate()
    sc = spark.sparkContext
    sc.setLogLevel(S.LOG_LEVEL)
    # ALS ignores checkpointInterval unless a checkpoint directory exists (Lecture 8, ALS practical issues)
    if "://" not in S.CHECKPOINT_DIR:
        Path(S.CHECKPOINT_DIR).mkdir(parents=True, exist_ok=True)
    sc.setCheckpointDir(S.CHECKPOINT_DIR)

    record_environment(spark, app_name)

    if not quiet:
        print("=" * 65)
        print(f"{app_name}")
        print(f"  Spark {spark.version} | mode {S.RUN_MODE} | master {sc.master} | "
              f"parallelism {sc.defaultParallelism}")
        print(f"  data {S.DATA_DIR} | sample fraction {S.SAMPLE_FRACTION} | UI {sc.uiWebUrl}")
        print("=" * 65)
    return spark


def _host_memory_gib():
    try:
        return round(os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES") / 1024 ** 3, 1)
    except (ValueError, OSError, AttributeError):   # not available on Windows
        return None


def _cpu_model():
    try:
        for line in Path("/proc/cpuinfo").read_text().splitlines():
            if line.startswith("model name"):
                return re.sub(r"\s+", " ", line.split(":", 1)[1]).strip()
    except OSError:
        pass
    import platform
    return platform.processor() or None


def record_environment(spark: SparkSession, app_name: str) -> None:
    """
    Append where this step ran to outputs/run_environment.json (one entry per app),
    so the report states the hardware of the run that produced its numbers
    instead of a hand-written description.
    """
    import platform
    sc = spark.sparkContext
    conf = sc.getConf()
    entry = {
        "run_mode": S.RUN_MODE,
        "master": sc.master,
        "default_parallelism": sc.defaultParallelism,
        "spark_version": spark.version,
        "driver_memory": conf.get("spark.driver.memory", None),
        "executor_memory": conf.get("spark.executor.memory", None),
        "host_logical_cpus": os.cpu_count(),
        "host_memory_gib": _host_memory_gib(),
        "cpu_model": _cpu_model(),
        "os": f"{platform.system()} {platform.release()}",
        "in_docker": Path("/.dockerenv").exists(),
        "sample_fraction": S.SAMPLE_FRACTION,
        "started": time.strftime("%Y-%m-%d %H:%M:%S"),
    }
    path = output_path("run_environment.json")
    try:
        data = json.loads(path.read_text()) if path.exists() else {}
    except ValueError:
        data = {}
    data[app_name] = entry
    path.write_text(json.dumps(data, indent=2))


# ----------------------------------------------------------------------
# File system: local folders and gs:// buckets through Hadoop's FileSystem API
# ----------------------------------------------------------------------
def _hadoop_path(spark: SparkSession, uri: str):
    jvm = spark.sparkContext._jvm
    path = jvm.org.apache.hadoop.fs.Path(uri)
    return path, path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())


def fs_exists(spark: SparkSession, uri: str) -> bool:
    path, fs = _hadoop_path(spark, uri)
    return bool(fs.exists(path))


def fs_size_mib(spark: SparkSession, uri: str) -> float:
    """Size of a file or folder in MiB (1024^2 bytes), local or in a bucket."""
    path, fs = _hadoop_path(spark, uri)
    return fs.getContentSummary(path).getLength() / (1024 * 1024)


def finish(spark: SparkSession) -> None:
    """
    Release cached data and stop Spark. On Dataproc the driver's local outputs/
    folder is first copied to OUTPUT_URI (a gs:// folder) so they survive the job.
    """
    output_uri = S.env_str("OUTPUT_URI", "")
    if output_uri and S.OUTPUT_DIR.exists():
        jvm = spark.sparkContext._jvm
        dst, fs = _hadoop_path(spark, output_uri)
        for f in S.OUTPUT_DIR.rglob("*"):
            if f.is_file():
                rel = f.relative_to(S.OUTPUT_DIR).as_posix()
                fs.copyFromLocalFile(False, True, jvm.org.apache.hadoop.fs.Path(f.resolve().as_uri()),
                                     jvm.org.apache.hadoop.fs.Path(f"{output_uri.rstrip('/')}/{rel}"))
        print(f"Outputs copied to {output_uri}")
    spark.catalog.clearCache()
    spark.stop()


def require_inputs(spark: SparkSession, uris: list, hint: str) -> None:
    missing = [u for u in uris if not fs_exists(spark, u)]
    if missing:
        spark.stop()
        raise SystemExit("Missing input(s):\n  " + "\n  ".join(missing) + f"\n{hint}")


# ----------------------------------------------------------------------
# Query plans: "measure, don't guess" (Lecture 7, explain())
# ----------------------------------------------------------------------
def save_plan(df, name: str, mode: str = "formatted") -> str:
    """Write the physical plan of df to outputs/plans/<name>.txt and return it."""
    plan = df.sparkSession.sparkContext._jvm.PythonSQLUtils.explainString(df._jdf.queryExecution(), mode)
    plan_dir = S.OUTPUT_DIR / "plans"
    plan_dir.mkdir(parents=True, exist_ok=True)
    (plan_dir / f"{name}.txt").write_text(plan, encoding="utf-8")
    return plan


def plan_facts(plan: str) -> dict:
    """
    The operators we care about in a plan: shuffles, broadcasts, join strategies, partition pruning.

    A "formatted" plan lists every operator twice (tree + numbered details), so the
    operators are counted from the numbered detail headers "(n) Name ..." only.
    """
    ops = re.findall(r"^\(\d+\) (\w+)", plan, flags=re.MULTILINE)
    if not ops:   # other explain modes: one operator per tree line
        ops = re.findall(r"^[\s:+\-*]*(\w+)", plan, flags=re.MULTILINE)
    count = lambda name: sum(op == name for op in ops)  # noqa: E731
    return {
        "shuffle_exchanges": count("Exchange"),
        "broadcast_exchanges": count("BroadcastExchange"),
        "broadcast_hash_joins": count("BroadcastHashJoin"),
        "broadcast_nested_loop_joins": count("BroadcastNestedLoopJoin"),
        "sort_merge_joins": count("SortMergeJoin"),
        "partition_filters": bool(re.search(r"PartitionFilters: \[[^\]]", plan)),
    }


# ----------------------------------------------------------------------
# Timing and small output helpers
# ----------------------------------------------------------------------
def timed_repeats(fn, repeats: int = 5, warmup: bool = True) -> dict:
    """
    Run fn() `repeats` times after one discarded warm-up call and return
    median / mean / stdev / min / max in seconds. fn must end with an action,
    otherwise only Spark's plan building is timed.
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


def output_path(name: str) -> Path:
    S.OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    return S.OUTPUT_DIR / name


def write_json(name_or_path, payload: dict) -> None:
    path = name_or_path if isinstance(name_or_path, Path) else output_path(name_or_path)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2, default=str)


def write_rows_csv(name: str, rows: list, columns: list | None = None) -> None:
    """Write a list of dicts as CSV (the 'results.append(...)' pattern of the recitations)."""
    import csv
    columns = columns or (list(rows[0].keys()) if rows else [])
    with open(output_path(name), "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=columns, extrasaction="ignore")
        writer.writeheader()
        for r in rows:
            writer.writerow({c: ("" if r.get(c) is None else r.get(c)) for c in columns})


def max_min_ratio(counts) -> float:
    counts = list(counts)
    if not counts or min(counts) == 0:
        return float("inf") if counts else 0.0
    return max(counts) / min(counts)
