#!/usr/bin/env bash
# End-to-end smoke test on synthetic data: every Spark step, small grids, minutes not hours.
#
#   ./scripts/dev/smoke_test.sh            # runs inside the project Docker image (docker build -t yzv411-spark:3.5.5 .)
#   SMOKE_DIR=/some/dir ./scripts/dev/smoke_test.sh
#
# It never touches data/ or outputs/: data and results go to $SMOKE_DIR (default .spark-work/smoke).
# The numbers it produces are meaningless; it only proves the code paths run (Recitation 3: test the
# environment before the long job).
set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
SMOKE_DIR="${SMOKE_DIR:-$PROJECT_DIR/.spark-work/smoke}"
IMAGE="${IMAGE:-yzv411-spark:3.5.5}"

if [ ! -d /opt/spark ]; then
    # On the host: re-run this script inside the container.
    mkdir -p "$SMOKE_DIR"
    host_project="$PROJECT_DIR"; host_smoke="$(cd "$SMOKE_DIR" && pwd)"
    if pwd -W >/dev/null 2>&1; then            # Git Bash on Windows: give docker C:/... paths
        host_project="$(cd "$PROJECT_DIR" && pwd -W)"; host_smoke="$(cd "$SMOKE_DIR" && pwd -W)"
        export MSYS_NO_PATHCONV=1
    fi
    exec docker run --rm \
        -v "$host_project:/work:ro" -v "$host_smoke:/smoke" \
        -e SMOKE_DIR=/smoke -e STEPS="${STEPS:-}" \
        "$IMAGE" bash /work/scripts/dev/smoke_test.sh
fi

# ---------------- inside the container ----------------
export PROJECT_DIR=/work
export RUN_MODE=local
export DATA_DIR="$SMOKE_DIR/data"
export OUTPUT_DIR="$SMOKE_DIR/outputs"
export SPARK_EVENT_LOG_DIR="$SMOKE_DIR/spark-events"
export SPARK_LOCAL_DIRS="$SMOKE_DIR/tmp"
export HOME="$SMOKE_DIR"              # ivy / python caches must be writable
export PYTHONDONTWRITEBYTECODE=1      # /work is read-only
# small everything
export SHUFFLE_PARTITIONS=8 NUM_PARTITIONS=4 ALS_BLOCKS=4 BENCH_REPEATS=1 TUNING_REPEATS=1 SINGLE_NODE_REPEATS=1
export ALS_RANK_GRID=4,8 ALS_REG_GRID=0.1,0.3 TUNE_SAMPLE_FRACTION=0.5 ALS_MAX_ITER=5 MIN_ITEM_BUYERS=5
export IMPLICIT_RANK_GRID=4,8 IMPLICIT_ALPHA_GRID=10,40 IMPLICIT_MAX_ITER=5 EVAL_USERS=500 COVERAGE_USERS=50
export BENCH_FP_MIN_SUPPORT=0.02 FP_MIN_SUPPORT=0.01
mkdir -p "$SPARK_EVENT_LOG_DIR" "$SPARK_LOCAL_DIRS" "$OUTPUT_DIR"
# the checkpoint dir defaults to $PROJECT_DIR/.spark-work, which is read-only here
export CHECKPOINT_DIR="$SMOKE_DIR/checkpoints"

run() {
    echo; echo "================ $* ================"
    local t0=$SECONDS
    /opt/spark/bin/spark-submit --driver-memory 2g --conf spark.log.level=WARN "$PROJECT_DIR/scripts/$@"
    echo "---- $1 OK ($((SECONDS - t0)) s)"
}

if [ ! -f "$DATA_DIR/raw/instacart/orders.csv" ]; then
    python3 "$PROJECT_DIR/scripts/dev/make_synthetic_data.py" "$DATA_DIR" 600
fi

STEPS="${STEPS:-01 02 03 07 04 10 08}"
for step in $STEPS; do
    case $step in
        01) run 01_etl_parquet.py ;;
        02) run 02_fpgrowth.py ;;
        03) run 03_als.py ;;
        07) run 07_als_implicit_ranking.py ;;
        04) BENCH_ENV=local run 04_benchmark_job.py 1 1 1
            python3 "$PROJECT_DIR/scripts/04b_parse_eventlogs.py" "$SPARK_EVENT_LOG_DIR" \
                "$OUTPUT_DIR/benchmark_stage_metrics_local.csv" ;;
        10) run 10_spark_tuning_experiments.py ;;
        08) run 08_single_node_baseline.py ;;
        *) echo "unknown step $step" >&2; exit 1 ;;
    esac
done
echo; echo "Smoke test passed. Outputs: $OUTPUT_DIR"
