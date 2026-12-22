#!/usr/bin/env bash
# Google Cloud / Dataproc settings for all scripts in this folder.
# Edit the four values marked EDIT (same placeholders as Recitation 1), or export
# them before running a script. Names follow the rules in Recitation 1, page 1.
PROJECT_ID="${PROJECT_ID:-yzv411e-your-project}"     # EDIT: your Google Cloud project
BUCKET="${BUCKET:-yzv411e-your-bucket}"              # EDIT: your Cloud Storage bucket (no gs://)
CLUSTER="${CLUSTER:-yzv411e-cluster}"                # EDIT: cluster name
REGION="${REGION:-europe-west1}"                     # EDIT: region (try another one on quota errors)

NUM_WORKERS="${NUM_WORKERS:-4}"                      # worker VMs; benchmarks use 1, 2 and 4 of them
MACHINE_TYPE="${MACHINE_TYPE:-e2-standard-4}"        # 4 vCPU, 16 GB
EXECUTOR_CORES="${EXECUTOR_CORES:-4}"                # = vCPUs per worker: one executor fills one VM
EXECUTOR_MEMORY="${EXECUTOR_MEMORY:-9g}"             # fits one executor (+ overhead) per e2-standard-4 VM
IMAGE_VERSION="${IMAGE_VERSION:-2.2-debian12}"       # Spark 3.5, Python 3.11

GCS_ROOT="gs://${BUCKET}/yzv411"
DATA_URI="${GCS_ROOT}/data"
OUTPUT_URI="${GCS_ROOT}/outputs"
EVENTLOG_URI="${GCS_ROOT}/eventlogs"
DRIVER_OUTPUT_DIR="/tmp/yzv411/outputs"              # on the master VM; copied to OUTPUT_URI after each job

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
