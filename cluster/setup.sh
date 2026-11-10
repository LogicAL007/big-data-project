#!/usr/bin/env bash
# One-time setup on macOS/Linux: Python 3.11 venv with the pinned dependencies.
# Usage: cluster/setup.sh
source "$(dirname "$0")/_common.sh"

command -v uv >/dev/null || die "uv not found. macOS: brew install uv | Linux: curl -LsSf https://astral.sh/uv/install.sh | sh"
detect_java
echo "Java:   $JAVA_HOME"

cd "$REPO_ROOT"
[[ -x "$PY" ]] || uv venv --python 3.11 "$VENV"
uv pip install --python "$PY" -r requirements.txt
uv pip install --python "$PY" --no-deps -e .

[[ -f .env ]] || { cp .env.example .env; echo "Created .env from .env.example. Edit MASTER_IP / WORKER_* now."; }

"$PY" - <<'EOF'
import platform, pyspark, numpy, pandas, pyarrow
print(f"Python  {platform.python_version()}  |  PySpark {pyspark.__version__}  |  "
      f"numpy {numpy.__version__}  pandas {pandas.__version__}  pyarrow {pyarrow.__version__}")
EOF
echo "Setup complete. Next: cluster/start-master.sh (master Mac) or cluster/start-worker.sh (teammates)."
