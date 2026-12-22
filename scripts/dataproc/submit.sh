#!/usr/bin/env bash
# Submit one pipeline step to Dataproc.
#
#   ./submit.sh <step.py> [KEY=VALUE ...] [-- <script args>] [@ <extra gcloud flags>]
#
# Example: ./submit.sh 01_etl_parquet.py
#          ./submit.sh 04_benchmark_job.py BENCH_ENV=dataproc -- 2 1 1 @ --properties=spark.executor.instances=2
#
# The scripts folder is shipped as a zip; job_entry.py sets the settings.py
# environment (RUN_MODE=dataproc, DATA_DIR=gs://...) and runs the step.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/config.sh"

STEP="${1:?usage: submit.sh <step.py> [KEY=VALUE ...] [-- args] [@ gcloud flags]}"; shift
ENTRY_ARGS=() ; GCLOUD_FLAGS=()
while [ $# -gt 0 ]; do
    if [ "$1" = "@" ]; then shift; GCLOUD_FLAGS=("$@"); break; fi
    ENTRY_ARGS+=("$1"); shift
done

ZIP="$PROJECT_DIR/.spark-work/yzv411_scripts.zip"
mkdir -p "$(dirname "$ZIP")"
( cd "$PROJECT_DIR/scripts" && python3 -m zipfile -c "$ZIP" ./*.py )

gcloud dataproc jobs submit pyspark "$PROJECT_DIR/scripts/dataproc/job_entry.py" \
    --cluster="$CLUSTER" --region="$REGION" \
    --py-files="$ZIP" \
    "${GCLOUD_FLAGS[@]}" \
    -- "${STEP%.py}" \
       RUN_MODE=dataproc DATA_DIR="$DATA_URI" OUTPUT_DIR="$DRIVER_OUTPUT_DIR" OUTPUT_URI="$OUTPUT_URI" \
       "${ENTRY_ARGS[@]}"
