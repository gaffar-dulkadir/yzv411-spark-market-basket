#!/usr/bin/env bash
# Multi-machine version of scripts/04_run_benchmarks.sh.
#
# One Dataproc cluster with NUM_WORKERS (4) worker VMs. Each run asks YARN for
# W executors (W = 1, 2, 4) with dynamic allocation off and EXECUTOR_CORES =
# all vCPUs of a VM, so each executor occupies its own machine: W executors
# ~ W machines with their own disks and network cards, unlike the local
# Standalone cluster where all workers share one host.
#
# Prerequisites: create_cluster.sh, upload_data.sh, ./submit.sh 01_etl_parquet.py
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/config.sh"

REPEATS="${REPEATS:-3}"
WORKER_COUNTS="${WORKER_COUNTS:-1 2 4}"

gcloud storage rm -r "${EVENTLOG_URI}" >/dev/null 2>&1 || true
gcloud storage rm "${OUTPUT_URI}/worker_benchmarks_dataproc.csv" >/dev/null 2>&1 || true

run_order=0
for REP in $(seq 1 "$REPEATS"); do
    # shellcheck disable=SC2086
    for W in $(shuf -e $WORKER_COUNTS); do
        run_order=$((run_order + 1))
        echo "=== Dataproc rep $REP/$REPEATS | run #$run_order | $W executor(s) x $EXECUTOR_CORES cores ==="
        "$(dirname "${BASH_SOURCE[0]}")/submit.sh" 04_benchmark_job.py \
            BENCH_ENV=dataproc CORES_PER_WORKER="$EXECUTOR_CORES" SPARK_EVENT_LOG_DIR="$EVENTLOG_URI" \
            -- "$W" "$REP" "$run_order" \
            @ --properties="spark.dynamicAllocation.enabled=false,spark.executor.instances=${W},spark.executor.cores=${EXECUTOR_CORES},spark.executor.memory=${EXECUTOR_MEMORY}"
    done
done

echo "Downloading results..."
mkdir -p "$PROJECT_DIR/outputs/eventlogs_dataproc"
gcloud storage cp "${OUTPUT_URI}/worker_benchmarks_dataproc.csv" "$PROJECT_DIR/outputs/"
gcloud storage cp -r "${EVENTLOG_URI}/*" "$PROJECT_DIR/outputs/eventlogs_dataproc/"
python3 "$PROJECT_DIR/scripts/04b_parse_eventlogs.py" \
    "$PROJECT_DIR/outputs/eventlogs_dataproc" "$PROJECT_DIR/outputs/benchmark_stage_metrics_dataproc.csv"
cat "$PROJECT_DIR/outputs/worker_benchmarks_dataproc.csv"
