#!/usr/bin/env bash
# Run one pipeline step inside the project Docker image, in local[*] mode.
# No Java or Python environment is needed on the host, only Docker.
#
#   docker build -t yzv411-spark:3.5.5 .
#   ./scripts/dev/docker_run.sh 01_etl_parquet.py
#   DRIVER_MEMORY=9g ./scripts/dev/docker_run.sh 02_fpgrowth.py   # full data: give Docker >= 12 GB
#   DRIVER_MEMORY=3g ./scripts/dev/docker_run.sh 08_single_node_baseline.py
#
# In local[*] mode the executors live inside the driver JVM: with 5g, FP-Growth at
# minSupport 0.005 on the full data spends most of its time in garbage collection.
#
# The repository is mounted at /work, so data/ and outputs/ are read and written in place.
# Every variable of scripts/settings.py that is set on the host is passed into the container.
# Shuffle and spill files stay inside the container (much faster than a Windows bind mount).
set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
IMAGE="${IMAGE:-yzv411-spark:3.5.5}"
STEP="${1:?usage: docker_run.sh <step.py> [args]}"; shift

host_project="$PROJECT_DIR"
if pwd -W >/dev/null 2>&1; then            # Git Bash on Windows: give docker a C:/... path
    host_project="$(cd "$PROJECT_DIR" && pwd -W)"
    export MSYS_NO_PATHCONV=1
fi

env_args=()
names="$(grep -oE 'env_(str|int|float|list)\("[A-Z_]+"' "$PROJECT_DIR/scripts/settings.py" | cut -d'"' -f2)"
for name in $names SINGLE_NODE_REPEATS WITH_SPARK BENCH_ENV CORES_PER_WORKER SPARK_EVENT_LOG_DIR; do
    case "$name" in RUN_MODE|PROJECT_DIR|DATA_DIR|OUTPUT_DIR|CHECKPOINT_DIR) continue ;; esac
    if [ -n "${!name:-}" ]; then env_args+=(-e "$name=${!name}"); fi
done

exec docker run --rm \
    -v "$host_project:/work" -w /work \
    -e PROJECT_DIR=/work -e RUN_MODE=local -e HOME=/tmp -e PYTHONDONTWRITEBYTECODE=1 \
    -e SPARK_LOCAL_DIRS=/tmp/spark-local \
    "${env_args[@]}" \
    "$IMAGE" /opt/spark/bin/spark-submit \
        --driver-memory "${DRIVER_MEMORY:-5g}" \
        --conf spark.log.level=WARN \
        "/work/scripts/$STEP" "$@"
