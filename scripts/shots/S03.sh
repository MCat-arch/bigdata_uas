#!/usr/bin/env bash
set -x
/root/venv-nyc/bin/pip check
/root/venv-nyc/bin/python - <<'PY'
import pyspark, xgboost, pandas, numpy, pyarrow, sklearn, matplotlib
print("pyspark      :", pyspark.__version__)
print("xgboost      :", xgboost.__version__)
print("pandas       :", pandas.__version__)
print("numpy        :", numpy.__version__)
print("pyarrow      :", pyarrow.__version__)
print("scikit-learn :", sklearn.__version__)
print("matplotlib   :", matplotlib.__version__)
PY
