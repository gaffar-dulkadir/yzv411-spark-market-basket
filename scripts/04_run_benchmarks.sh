#!/usr/bin/env bash
set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export PROJECT_DIR
export JAVA_HOME="$(find "$PROJECT_DIR/.jdk" -maxdepth 1 -mindepth 1 -type d | head -n 1)"
export PATH="$JAVA_HOME/bin:$PROJECT_DIR/.venv/bin:$PATH"
export PYSPARK_PYTHON="$PROJECT_DIR/.venv/bin/python"
export PYSPARK_DRIVER_PYTHON="$PROJECT_DIR/.venv/bin/python"
export SPARK_MASTER="spark://127.0.0.1:7077"
export CORES_PER_WORKER="2"

rm -f "$PROJECT_DIR/outputs/worker_benchmarks.csv"

for W in 1 2 4; do
    echo ""
    echo "============================================================"
    echo "  Starting Spark Cluster with $W worker(s) (2 cores, 2g each)"
    echo "============================================================"
    "$PROJECT_DIR/scripts/cluster.sh" start "$W" 2 2g
    "$PROJECT_DIR/scripts/cluster.sh" status

    # Save a snapshot of the Spark Master Web UI JSON for documentation
    curl -sf http://127.0.0.1:8080/json/ > "$PROJECT_DIR/outputs/spark_ui_${W}workers.json" || true

    "$PROJECT_DIR/.venv/bin/python" "$PROJECT_DIR/scripts/04_benchmark_job.py" "$W"
    "$PROJECT_DIR/scripts/cluster.sh" stop
    sleep 2
done

echo ""
echo "All worker benchmarks completed! Results:"
cat "$PROJECT_DIR/outputs/worker_benchmarks.csv"
