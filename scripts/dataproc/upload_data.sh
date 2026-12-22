#!/usr/bin/env bash
# Copy the raw CSVs (data/raw, see 00_download_data.sh) to the bucket.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/config.sh"

gcloud storage cp -r "$PROJECT_DIR/data/raw" "${DATA_URI}/"
gcloud storage ls -r "${DATA_URI}/raw"
