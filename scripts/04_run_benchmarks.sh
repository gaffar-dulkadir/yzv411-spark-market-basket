#!/usr/bin/env bash
# Runs the benchmark workload on the local Standalone cluster for 1, 2 and 4
# workers, REPEATS times each, in a shuffled order per repetition: a single,
# fixed-order run cannot separate the effect of the worker count from noise
# and from the OS page cache warming up. The multi-machine version of this
# script is scripts/dataproc/run_benchmarks.sh.
set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export PROJECT_DIR
export JAVA_HOME="$(find "$PROJECT_DIR/.jdk" -maxdepth 1 -mindepth 1 -type d | head -n 1)"
export PATH="$JAVA_HOME/bin:$PROJECT_DIR/.venv/bin:$PATH"
export PYSPARK_PYTHON="$PROJECT_DIR/.venv/bin/python"
export PYSPARK_DRIVER_PYTHON="$PROJECT_DIR/.venv/bin/python"
export SPARK_MASTER="spark://127.0.0.1:7077"
export RUN_MODE="standalone"
export BENCH_ENV="standalone"
export CORES_PER_WORKER="2"
export SPARK_EVENT_LOG_DIR="$PROJECT_DIR/outputs/eventlogs"

REPEATS="${REPEATS:-3}"
WORKER_COUNTS="${WORKER_COUNTS:-1 2 4}"

rm -f "$PROJECT_DIR/outputs/worker_benchmarks.csv"
rm -rf "$SPARK_EVENT_LOG_DIR"
mkdir -p "$SPARK_EVENT_LOG_DIR"

run_order=0
for REP in $(seq 1 "$REPEATS"); do
    # shellcheck disable=SC2086
    for W in $(shuf -e $WORKER_COUNTS); do
        run_order=$((run_order + 1))
        echo ""
        echo "============================================================"
        echo "  Rep $REP/$REPEATS | run #$run_order | $W worker(s) (2 cores, 2g each)"
        echo "============================================================"
        "$PROJECT_DIR/scripts/cluster.sh" start "$W" 2 2g
        "$PROJECT_DIR/scripts/cluster.sh" status
        "$PROJECT_DIR/.venv/bin/python" "$PROJECT_DIR/scripts/04_benchmark_job.py" "$W" "$REP" "$run_order"
        "$PROJECT_DIR/scripts/cluster.sh" stop
        sleep 2
    done
done

echo ""
echo "Extracting stage-level shuffle / GC metrics from Spark event logs..."
"$PROJECT_DIR/.venv/bin/python" "$PROJECT_DIR/scripts/04b_parse_eventlogs.py"

echo ""
echo "All worker benchmarks completed:"
cat "$PROJECT_DIR/outputs/worker_benchmarks.csv"
