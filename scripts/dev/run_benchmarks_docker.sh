#!/usr/bin/env bash
# The 1/2/4-worker benchmark of 04_run_benchmarks.sh, but inside the project
# Docker image: one container runs a Standalone master and N worker JVMs, so no
# local .jdk/.venv is needed. Same shuffled order and repeats as the original.
#
# Memory: the whole container must fit in Docker's memory limit. With the
# defaults (driver 2g + 4 workers x 1g + daemons) it fits in 8 GB. The original
# runs used 2g per worker; set WORKER_MEMORY=2g EXECUTOR_MEMORY=1800m if Docker
# has at least ~12 GB.
#
#   bash scripts/dev/run_benchmarks_docker.sh
#   REPEATS=1 WORKER_COUNTS="1 2" bash scripts/dev/run_benchmarks_docker.sh
set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
IMAGE="${IMAGE:-yzv411-spark:3.5.5}"
REPEATS="${REPEATS:-3}"
WORKER_COUNTS="${WORKER_COUNTS:-1 2 4}"
WORKER_CORES="${WORKER_CORES:-2}"
WORKER_MEMORY="${WORKER_MEMORY:-1g}"
EXECUTOR_MEMORY="${EXECUTOR_MEMORY:-900m}"
DRIVER_MEMORY="${DRIVER_MEMORY:-2g}"

if [ "${1:-}" != "--inside" ]; then
    host_project="$PROJECT_DIR"
    if pwd -W >/dev/null 2>&1; then   # Git Bash on Windows: docker needs a Windows path
        host_project="$(cd "$PROJECT_DIR" && pwd -W)"
        export MSYS_NO_PATHCONV=1
    fi
    exec docker run --rm -v "$host_project:/work" -w /work \
        -e HOME=/tmp -e PYTHONDONTWRITEBYTECODE=1 \
        -e REPEATS="$REPEATS" -e WORKER_COUNTS="$WORKER_COUNTS" -e WORKER_CORES="$WORKER_CORES" \
        -e WORKER_MEMORY="$WORKER_MEMORY" -e EXECUTOR_MEMORY="$EXECUTOR_MEMORY" \
        -e DRIVER_MEMORY="$DRIVER_MEMORY" \
        ${BENCH_REPEATS:+-e BENCH_REPEATS="$BENCH_REPEATS"} \
        "$IMAGE" bash /work/scripts/dev/run_benchmarks_docker.sh --inside
fi

# ---------------- inside the container ----------------
export PROJECT_DIR=/work RUN_MODE=standalone BENCH_ENV=standalone
export SPARK_MASTER="spark://127.0.0.1:7077" CORES_PER_WORKER="$WORKER_CORES"
export EXECUTOR_MEMORY SPARK_EVENT_LOG_DIR=/work/outputs/eventlogs
export SPARK_LOCAL_DIRS=/tmp/spark-local
SPARK_HOME=/opt/spark
LOGS=/tmp/spark-daemons
export SPARK_DAEMON_MEMORY=256m   # master / worker daemons only schedule; executors get WORKER_MEMORY
mkdir -p "$LOGS" "$SPARK_LOCAL_DIRS"

alive_workers() {
    curl -sf http://127.0.0.1:8080/json/ | python3 -c \
        "import sys, json; print(sum(w.get('state') == 'ALIVE' for w in json.load(sys.stdin).get('workers', [])))" \
        2>/dev/null || echo 0
}

start_cluster() {
    local n="$1"
    "$SPARK_HOME/bin/spark-class" org.apache.spark.deploy.master.Master \
        --host 127.0.0.1 --port 7077 --webui-port 8080 > "$LOGS/master.log" 2>&1 &
    for _ in $(seq 1 30); do curl -sf http://127.0.0.1:8080/json/ >/dev/null 2>&1 && break; sleep 1; done
    for i in $(seq 1 "$n"); do
        "$SPARK_HOME/bin/spark-class" org.apache.spark.deploy.worker.Worker spark://127.0.0.1:7077 \
            --host 127.0.0.1 --cores "$WORKER_CORES" --memory "$WORKER_MEMORY" \
            --webui-port $((8080 + i)) --work-dir "/tmp/spark-worker-$i" > "$LOGS/worker-$i.log" 2>&1 &
    done
    for _ in $(seq 1 60); do
        [ "$(alive_workers)" -ge "$n" ] && { echo "Cluster ready: 1 master + $n worker(s)"; return 0; }
        sleep 1
    done
    echo "Workers did not register:"; tail -20 "$LOGS"/*.log; exit 1
}

stop_cluster() {
    pkill -f org.apache.spark.deploy.worker.Worker 2>/dev/null || true
    pkill -f org.apache.spark.deploy.master.Master 2>/dev/null || true
    sleep 3
    rm -rf /tmp/spark-worker-*
}

rm -f /work/outputs/worker_benchmarks.csv
rm -rf "$SPARK_EVENT_LOG_DIR"
mkdir -p "$SPARK_EVENT_LOG_DIR"

run_order=0
for REP in $(seq 1 "$REPEATS"); do
    # shellcheck disable=SC2086
    for W in $(shuf -e $WORKER_COUNTS); do
        run_order=$((run_order + 1))
        echo ""
        echo "=== Rep $REP/$REPEATS | run #$run_order | $W worker(s) ($WORKER_CORES cores, $WORKER_MEMORY each) ==="
        start_cluster "$W"
        "$SPARK_HOME/bin/spark-submit" --master "$SPARK_MASTER" --driver-memory "$DRIVER_MEMORY" \
            --conf spark.log.level=WARN /work/scripts/04_benchmark_job.py "$W" "$REP" "$run_order"
        stop_cluster
    done
done

echo ""
echo "Extracting stage-level shuffle / GC metrics from Spark event logs..."
python3 /work/scripts/04b_parse_eventlogs.py
echo ""
cat /work/outputs/worker_benchmarks.csv
