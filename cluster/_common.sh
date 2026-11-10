# Shared helpers for the macOS/Linux cluster scripts. Source this file; don't run it.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
VENV="$REPO_ROOT/.venv"
PY="$VENV/bin/python"

die() { echo "ERROR: $*" >&2; exit 1; }

load_env() {
  if [[ -f "$REPO_ROOT/.env" ]]; then
    set -a; source "$REPO_ROOT/.env"; set +a
  else
    die ".env not found. Run: cp .env.example .env  (then set MASTER_IP)"
  fi
}

require_venv() {
  [[ -x "$PY" ]] || die "Python venv missing. Run: cluster/setup.sh"
}

detect_java() {
  if [[ -n "${JAVA_HOME:-}" && -x "$JAVA_HOME/bin/java" ]]; then return; fi
  local candidates=(
    "$(/usr/libexec/java_home -v 17 2>/dev/null || true)"
    /opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home
    /usr/local/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home
    /usr/lib/jvm/*17*
  )
  for c in "${candidates[@]}"; do
    if [[ -n "$c" && -x "$c/bin/java" ]]; then export JAVA_HOME="$c"; return; fi
  done
  die "Java 17 not found. macOS: brew install openjdk@17 | Ubuntu: sudo apt install openjdk-17-jdk"
}

# IP that OTHER machines should use to reach this one.
detect_ip() {
  if [[ "${USE_TAILSCALE:-0}" == "1" ]] && command -v tailscale >/dev/null; then
    tailscale ip -4 | head -1; return
  fi
  if [[ "$(uname)" == "Darwin" ]]; then
    local iface; iface="$(route -n get default 2>/dev/null | awk '/interface:/{print $2}')"
    ipconfig getifaddr "${iface:-en0}" 2>/dev/null || ipconfig getifaddr en0 2>/dev/null || ipconfig getifaddr en1
  else
    hostname -I | awk '{print $1}'
  fi
}

# pip-installed PySpark ships the full Spark runtime (bin/spark-class + jars), so the
# venv is the single source of the Spark version on every machine.
spark_home() {
  "$PY" -c 'import os, pyspark; print(os.path.dirname(pyspark.__file__))'
}
