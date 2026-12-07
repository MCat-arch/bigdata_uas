#!/usr/bin/env bash
set -x
cd /mnt/d/nyc-property-xgboost
/root/venv-nyc/bin/python - <<'PY'
import json
d = json.load(open("results/reports/two_stage_validation.json"))
b, t = d["baseline"]["metrics"], d["two_stage"]["metrics"]
print(f"=== VALIDATION (n={d['n_validation']}) : baseline vs two-stage ===")
print(f'{"model":22s} {"MAE":>10s} {"RMSE":>10s} {"R2":>8s} {"median AE":>11s}')
print(f'{"baseline":22s} {b["mae"]:10,.0f} {b["rmse"]:10,.0f} {b["r2"]:8.4f} {b["median_ae"]:11,.0f}')
print(f'{"two-stage":22s} {t["mae"]:10,.0f} {t["rmse"]:10,.0f} {t["r2"]:8.4f} {t["median_ae"]:11,.0f}')
print(f'{"delta (base - two)":22s} {b["mae"]-t["mae"]:+10,.0f}')
print(f'classifier: AUC {d["two_stage"]["classification"]["auc"]:.4f}'
      f' | accuracy {d["two_stage"]["classification"]["accuracy"]:.4f}'
      f' | actual high {d["two_stage"]["n_actual_high"]}/{d["n_validation"]}')
print()
print("=== MAE per price band ===")
for k, v in d["two_stage"]["by_band"].items():
    print(f'{k:12s} n={v["n"]:>5} baseline={d["baseline"]["by_band"][k]["mae"]:>10,.0f}'
          f' two-stage={v["mae"]:>10,.0f}')
print()
print("fit seconds:", d["fit_seconds"])
PY
