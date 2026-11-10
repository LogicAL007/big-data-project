#!/usr/bin/env bash
# Start a Spark worker in the foreground and register it with the master (Ctrl+C stops it).
# Usage: cluster/start-worker.sh [-c CORES] [-m MEMORY]      e.g. -c 2 -m 4g
source "$(dirname "$0")/_common.sh"
load_env; require_venv; detect_java

CORES="${WORKER_CORES:-2}"; MEMORY="${WORKER_MEMORY:-4g}"
while getopts "c:m:" opt; do
  case "$opt" in
    c) CORES="$OPTARG" ;;
    m) MEMORY="$OPTARG" ;;
    *) die "usage: $0 [-c CORES] [-m MEMORY]" ;;
  esac
done

MASTER="${MASTER_IP:?Set MASTER_IP in .env}"
MASTER_PORT="${SPARK_MASTER_PORT:-7077}"
HOST="${WORKER_IP:-$(detect_ip)}"
[[ -n "$HOST" ]] || die "Could not detect this machine's IP. Set WORKER_IP in .env."

"$PY" "$REPO_ROOT/cluster/check_ports.py" --host "$MASTER" --ports "$MASTER_PORT" --quiet \
  || die "Cannot reach the master at $MASTER:$MASTER_PORT. Is it running? Same network/Tailscale?"

export SPARK_HOME="$(spark_home)"
export SPARK_LOCAL_IP="$HOST"
# Executors launch "python" from PATH: put this machine's venv (Python 3.11) first.
export PATH="$VENV/bin:$JAVA_HOME/bin:$PATH"
mkdir -p "$REPO_ROOT/.spark/work"

echo "Worker $HOST ($CORES cores, $MEMORY) -> spark://$MASTER:$MASTER_PORT  | UI http://$HOST:${WORKER_WEBUI_PORT:-8081}"
exec "$SPARK_HOME/bin/spark-class" org.apache.spark.deploy.worker.Worker \
  --host "$HOST" --port "${WORKER_PORT:-7100}" --webui-port "${WORKER_WEBUI_PORT:-8081}" \
  --cores "$CORES" --memory "$MEMORY" --work-dir "$REPO_ROOT/.spark/work" \
  "spark://$MASTER:$MASTER_PORT"
