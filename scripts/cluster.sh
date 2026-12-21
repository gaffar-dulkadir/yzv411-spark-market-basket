#!/usr/bin/env bash
set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export JAVA_HOME="$(find "$PROJECT_DIR/.jdk" -maxdepth 1 -mindepth 1 -type d | head -n 1)"
export PATH="$JAVA_HOME/bin:$PROJECT_DIR/.venv/bin:$PATH"
export PYSPARK_PYTHON="$PROJECT_DIR/.venv/bin/python"
export PYSPARK_DRIVER_PYTHON="$PROJECT_DIR/.venv/bin/python"

SPARK_HOME="$("$PROJECT_DIR/.venv/bin/python" -c "import pyspark, os; print(os.path.dirname(pyspark.__file__))")"
export SPARK_HOME
export SPARK_LOCAL_DIRS="$PROJECT_DIR/.spark-work/tmp"
export SPARK_LOG_DIR="$PROJECT_DIR/.spark-work/logs"
export SPARK_PID_DIR="$PROJECT_DIR/.spark-work/pids"
export SPARK_WORKER_DIR="$PROJECT_DIR/.spark-work/work"
export SPARK_MASTER_HOST="127.0.0.1"
export SPARK_MASTER_PORT="7077"
export SPARK_MASTER_WEBUI_PORT="8080"

mkdir -p "$SPARK_LOCAL_DIRS" "$SPARK_LOG_DIR" "$SPARK_PID_DIR" "$SPARK_WORKER_DIR"

stop_cluster() {
    echo "Stopping Spark workers and master..."
    if [ -d "$SPARK_PID_DIR" ]; then
        for pidfile in "$SPARK_PID_DIR"/*.pid; do
            [ -e "$pidfile" ] || continue
            pid="$(cat "$pidfile" 2>/dev/null || true)"
            if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
                kill "$pid" 2>/dev/null || true
            fi
            rm -f "$pidfile"
        done
    fi
    sleep 2
    # Clean up any leftover worker/master processes belonging to this project
    pkill -f "$PROJECT_DIR/.spark-work" 2>/dev/null || true
    echo "Cluster stopped."
}

start_cluster() {
    local num_workers="${1:-2}"
    local worker_cores="${2:-2}"
    local worker_mem="${3:-2g}"

    stop_cluster >/dev/null 2>&1 || true

    echo "Starting Spark Master at spark://127.0.0.1:7077 (UI: http://127.0.0.1:8080)..."
    nohup "$SPARK_HOME/bin/spark-class" org.apache.spark.deploy.master.Master \
        --host 127.0.0.1 --port 7077 --webui-port 8080 \
        > "$SPARK_LOG_DIR/master.log" 2>&1 &
    echo $! > "$SPARK_PID_DIR/master.pid"

    # Wait for master Web UI to respond
    for i in $(seq 1 20); do
        if curl -sf http://127.0.0.1:8080/json/ >/dev/null 2>&1; then
            break
        fi
        sleep 1
    done

    echo "Starting $num_workers Spark Worker(s) (${worker_cores} cores, ${worker_mem} RAM each)..."
    for i in $(seq 1 "$num_workers"); do
        local webui_port=$((8080 + i))
        nohup "$SPARK_HOME/bin/spark-class" org.apache.spark.deploy.worker.Worker \
            spark://127.0.0.1:7077 \
            --host 127.0.0.1 \
            --cores "$worker_cores" \
            --memory "$worker_mem" \
            --webui-port "$webui_port" \
            --work-dir "$SPARK_WORKER_DIR/worker-$i" \
            > "$SPARK_LOG_DIR/worker-$i.log" 2>&1 &
        echo $! > "$SPARK_PID_DIR/worker-$i.pid"
    done

    # Wait until all workers register with master
    for attempt in $(seq 1 30); do
        alive="$(curl -sf http://127.0.0.1:8080/json/ | "$PROJECT_DIR/.venv/bin/python" -c "import sys, json; d=json.load(sys.stdin); print(len([w for w in d.get('workers', []) if w.get('state')=='ALIVE']))" 2>/dev/null || echo 0)"
        if [ "$alive" -ge "$num_workers" ]; then
            echo "Spark cluster ready: 1 Master + $alive ALIVE Worker(s)."
            return 0
        fi
        sleep 1
    done

    echo "Warning: Timed out waiting for all $num_workers workers to register."
    return 1
}

status_cluster() {
    curl -sf http://127.0.0.1:8080/json/ | "$PROJECT_DIR/.venv/bin/python" -c "
import sys, json
d = json.load(sys.stdin)
workers = d.get('workers', [])
print(f\"Master URL: {d.get('url')} | Status: {d.get('status')} | Cores: {d.get('cores')} | Memory: {d.get('memory')} MB\")
for w in workers:
    print(f\"  - {w['id']}: {w['state']} ({w['cores']} cores, {w['memory']} MB)\")
" || { echo "Spark Master is not running."; return 1; }
}

case "${1:-}" in
    start)  start_cluster "${2:-2}" "${3:-2}" "${4:-2g}" ;;
    stop)   stop_cluster ;;
    status) status_cluster ;;
    *)
        echo "Usage: $0 {start [num_workers] [cores_per_worker] [mem_per_worker]|stop|status}"
        exit 1
        ;;
esac
