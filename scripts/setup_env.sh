#!/usr/bin/env bash
# Setup environment proyek NYC Property XGBoost (WSL2 Ubuntu 24.04)
# Jalankan sebagai root: wsl -d Ubuntu-24.04 -u root -- bash scripts/setup_env.sh
set -euo pipefail

PROJECT_DIR=/mnt/d/nyc-property-xgboost
VENV=/root/venv-nyc

echo "== OS =="; cat /etc/os-release | head -3
echo "== CPU/RAM/DISK =="; nproc; free -h | head -2; df -h "$PROJECT_DIR" | tail -1
echo "== Python =="; python3 --version
echo "== Java =="; java -version 2>&1 | head -2; echo "JAVA_HOME=$(readlink -f "$(which java)")"

if [ ! -x "$VENV/bin/python" ]; then
  python3 -m venv "$VENV"
fi
"$VENV/bin/pip" install -q --upgrade pip setuptools wheel
"$VENV/bin/pip" install -q pyspark==3.5.3 xgboost==2.1.4 pandas numpy pyarrow matplotlib scikit-learn psutil

"$VENV/bin/python" - <<'PY'
import pyspark, xgboost, pandas, numpy, pyarrow, matplotlib, sklearn, psutil
print("pyspark", pyspark.__version__)
print("xgboost", xgboost.__version__)
print("pandas", pandas.__version__, "| numpy", numpy.__version__)
print("pyarrow", pyarrow.__version__, "| matplotlib", matplotlib.__version__)
print("scikit-learn", sklearn.__version__, "| psutil", psutil.__version__)
from xgboost.spark import SparkXGBRegressor
print("SparkXGBRegressor import OK")
PY

"$VENV/bin/pip" check
