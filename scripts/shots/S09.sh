#!/usr/bin/env bash
set -x
cd /mnt/d/nyc-property-xgboost
/root/venv-nyc/bin/python - <<'PY'
import json
d = json.load(open("results/reports/candidate_screening.json"))
print("split:", d["split"], "| train rows:", d["train_rows"], "| validation rows:", d["validation_rows"])
print(f'{"candidate":22s} {"val MAE":>10s} {"val RMSE":>10s} {"val R2":>7s} {"train MAE":>10s} {"gap":>9s} {"time":>6s}')
for r in d["results"]:
    print(f'{r["candidate"]:22s} {r["val_mae"]:10,.0f} {r["val_rmse"]:10,.0f} '
          f'{r["val_r2"]:7.4f} {r["train_mae"]:10,.0f} {r["gap_mae"]:9,.0f} {r["fit_seconds"]:5.1f}s')
print("best by validation MAE:", d["best_by_val_mae"])
PY
