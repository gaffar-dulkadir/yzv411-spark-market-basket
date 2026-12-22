#!/usr/bin/env bash
# Create the Dataproc cluster used for the multi-machine benchmark.
# Flags follow Recitation 1 (standard disks, small boot disks, auto-delete when idle).
# REMEMBER: delete the cluster when you are done (./delete_cluster.sh).
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/config.sh"

gcloud config set project "$PROJECT_ID"
gcloud storage buckets describe "gs://${BUCKET}" >/dev/null 2>&1 || \
    gcloud storage buckets create "gs://${BUCKET}" --location="$REGION"

gcloud dataproc clusters create "$CLUSTER" \
    --region="$REGION" \
    --image-version="$IMAGE_VERSION" \
    --num-workers="$NUM_WORKERS" \
    --master-machine-type="$MACHINE_TYPE" \
    --worker-machine-type="$MACHINE_TYPE" \
    --master-boot-disk-type=pd-standard --master-boot-disk-size=50GB \
    --worker-boot-disk-type=pd-standard --worker-boot-disk-size=50GB \
    --optional-components=JUPYTER \
    --enable-component-gateway \
    --delete-max-idle=2h

gcloud dataproc clusters list --region="$REGION"
