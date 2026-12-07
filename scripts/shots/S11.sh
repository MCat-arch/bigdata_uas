#!/usr/bin/env bash
set -x
cd /mnt/d/nyc-property-xgboost
/root/venv-nyc/bin/python - <<'PY'
import json
m = json.load(open("data/output/metrics/final_test_metrics.json"))
print(f"=== FINAL TEST METRICS (n = {m['n_test']}) ===")
print(f"MAE  : {m['mae']:>15,.2f} USD")
print(f"RMSE : {m['rmse']:>15,.2f} USD")
print(f"R2   : {m['r2']:>15.4f}")
print(f"MAPE : {m['mape']:>15.4f}")
print()
print("=== PER BOROUGH ===")
for b, v in m["per_borough"].items():
    print(f"{b:<14} n={v['n']:>4}  MAE={v['mae']:>12,.0f}  RMSE={v['rmse']:>12,.0f}")
PY
