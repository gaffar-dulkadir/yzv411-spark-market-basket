#!/usr/bin/env bash
set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export PROJECT_DIR
if [ ! -d "$PROJECT_DIR/.jdk" ] || [ ! -x "$PROJECT_DIR/.venv/bin/python" ]; then
    echo "Java (.jdk/) or the Python environment (.venv/) is missing: run ./scripts/00_setup.sh first." >&2
    exit 1
fi
export JAVA_HOME="$(find "$PROJECT_DIR/.jdk" -maxdepth 1 -mindepth 1 -type d | head -n 1)"
export PATH="$JAVA_HOME/bin:$PROJECT_DIR/.venv/bin:$PATH"
export PYSPARK_PYTHON="$PROJECT_DIR/.venv/bin/python"
export PYSPARK_DRIVER_PYTHON="$PROJECT_DIR/.venv/bin/python"
export SPARK_MASTER="${SPARK_MASTER:-spark://127.0.0.1:7077}"
export SPARK_LOCAL_DIRS="$PROJECT_DIR/.spark-work/tmp"
mkdir -p "$SPARK_LOCAL_DIRS"

exec "$PROJECT_DIR/.venv/bin/python" "$@"
