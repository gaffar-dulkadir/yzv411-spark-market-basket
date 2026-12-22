#!/usr/bin/env bash
# IMPORTANT: delete the cluster at the end (Recitation 4-5 Dataproc notes).
# The bucket and its data stay; delete them in the console when no longer needed.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/config.sh"

gcloud dataproc clusters delete "$CLUSTER" --region="$REGION" --quiet
gcloud dataproc clusters list --region="$REGION"
