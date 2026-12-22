"""
Step 4b: per-stage-group metrics from Spark event logs.

"Measure, don't guess" (Lecture 7): instead of assuming why FP-Growth slows
down with more workers, aggregate per benchmark application and job group
("fpgrowth" / "als"):
shuffle read/write volume, shuffle fetch-wait time, JVM GC time, executor
run time and spilled bytes.

Pure Python (no Spark needed): reads outputs/eventlogs/* written by
04_benchmark_job.py and writes outputs/benchmark_stage_metrics.csv.
"""

import csv
import json
import os
import re
import sys
from collections import defaultdict
from pathlib import Path

MB = 1024 * 1024
FIELDS = ["app_id", "app_name", "env", "workers", "rep", "group", "tasks",
          "shuffle_read_mb", "shuffle_write_mb", "fetch_wait_sec", "shuffle_write_sec",
          "gc_sec", "executor_run_sec", "gc_share_of_run", "memory_spilled_mb", "disk_spilled_mb"]


def parse_log(path: Path):
    app_id = app_name = None
    stage_group = {}
    agg = defaultdict(lambda: defaultdict(float))
    with open(path, encoding="utf-8") as f:
        for line in f:
            try:
                ev = json.loads(line)
            except json.JSONDecodeError:
                continue
            kind = ev.get("Event")
            if kind == "SparkListenerApplicationStart":
                app_id, app_name = ev.get("App ID"), ev.get("App Name")
            elif kind == "SparkListenerJobStart":
                group = (ev.get("Properties") or {}).get("spark.jobGroup.id", "other")
                for sid in ev.get("Stage IDs", []):
                    stage_group.setdefault(sid, group)
            elif kind == "SparkListenerTaskEnd":
                tm = ev.get("Task Metrics") or {}
                g = agg[stage_group.get(ev.get("Stage ID"), "other")]
                sr = tm.get("Shuffle Read Metrics") or {}
                sw = tm.get("Shuffle Write Metrics") or {}
                g["tasks"] += 1
                g["shuffle_read"] += sr.get("Remote Bytes Read", 0) + sr.get("Local Bytes Read", 0)
                g["fetch_wait_ms"] += sr.get("Fetch Wait Time", 0)
                g["shuffle_write"] += sw.get("Shuffle Bytes Written", 0)
                g["shuffle_write_ns"] += sw.get("Shuffle Write Time", 0)
                g["gc_ms"] += tm.get("JVM GC Time", 0)
                g["run_ms"] += tm.get("Executor Run Time", 0)
                g["mem_spill"] += tm.get("Memory Bytes Spilled", 0)
                g["disk_spill"] += tm.get("Disk Bytes Spilled", 0)
    return app_id, app_name, agg


def rows_for(path: Path):
    app_id, app_name, agg = parse_log(path)
    m = re.search(r"Benchmark-(?:([a-z]+)-)?(\d+)workers-rep(\d+)", app_name or "")
    env, workers, rep = ((m.group(1) or "standalone"), int(m.group(2)), int(m.group(3))) if m else (None, None, None)
    for group, g in sorted(agg.items()):
        yield {
            "app_id": app_id, "app_name": app_name, "env": env, "workers": workers, "rep": rep, "group": group,
            "tasks": int(g["tasks"]),
            "shuffle_read_mb": round(g["shuffle_read"] / MB, 2),
            "shuffle_write_mb": round(g["shuffle_write"] / MB, 2),
            "fetch_wait_sec": round(g["fetch_wait_ms"] / 1000, 3),
            "shuffle_write_sec": round(g["shuffle_write_ns"] / 1e9, 3),
            "gc_sec": round(g["gc_ms"] / 1000, 3),
            "executor_run_sec": round(g["run_ms"] / 1000, 3),
            "gc_share_of_run": round(g["gc_ms"] / g["run_ms"], 4) if g["run_ms"] else 0.0,
            "memory_spilled_mb": round(g["mem_spill"] / MB, 2),
            "disk_spilled_mb": round(g["disk_spill"] / MB, 2),
        }


def main(log_dir: Path = None, out_file: Path = None):
    base_dir = Path(os.environ.get("PROJECT_DIR", Path(__file__).resolve().parent.parent))
    log_dir = log_dir or Path(os.environ.get("SPARK_EVENT_LOG_DIR", base_dir / "outputs" / "eventlogs"))
    out_file = out_file or base_dir / "outputs" / "benchmark_stage_metrics.csv"
    logs = [p for p in sorted(log_dir.glob("*")) if p.is_file() and not p.name.endswith(".inprogress")]
    if not logs:
        print(f"No event logs found in {log_dir}")
        return 1
    rows = [r for p in logs for r in rows_for(p)]
    skipped = len({r["app_id"] for r in rows if not r.get("workers")})
    rows = [r for r in rows if r.get("workers")]   # only benchmark applications (name ...-<n>workers-rep<r>)
    if skipped:
        print(f"  skipped {skipped} non-benchmark application(s) in {log_dir}")
    with open(out_file, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=FIELDS)
        writer.writeheader()
        writer.writerows(rows)
    print(f"Wrote {len(rows)} rows from {len(logs)} event logs to {out_file}")
    return 0


if __name__ == "__main__":
    # optional: 04b_parse_eventlogs.py <event log dir> <output csv>
    sys.exit(main(*(Path(a) for a in sys.argv[1:3])))
