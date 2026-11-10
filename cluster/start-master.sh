#!/usr/bin/env bash
# Start the Spark standalone master in the foreground (Ctrl+C stops it).
# Usage: cluster/start-master.sh
source "$(dirname "$0")/_common.sh"
load_env; require_venv; detect_java

HOST="${MASTER_IP:?Set MASTER_IP in .env}"
PORT="${SPARK_MASTER_PORT:-7077}"
UI="${SPARK_MASTER_WEBUI_PORT:-8080}"
export SPARK_HOME="$(spark_home)"
export SPARK_LOCAL_IP="$HOST"

# Binding succeeds only if MASTER_IP belongs to this machine (catches stale IPs after a network change).
"$PY" -c 'import socket, sys; socket.socket().bind((sys.argv[1], 0))' "$HOST" 2>/dev/null \
  || die "MASTER_IP=$HOST is not an address of this machine (current IP: $(detect_ip)). Update .env."

cat <<EOF
Spark master  spark://$HOST:$PORT
Master UI     http://$HOST:$UI
Workers join with: cluster/start-worker.sh   (Windows: cluster\\start-worker.ps1)
EOF
exec "$SPARK_HOME/bin/spark-class" org.apache.spark.deploy.master.Master \
  --host "$HOST" --port "$PORT" --webui-port "$UI"
