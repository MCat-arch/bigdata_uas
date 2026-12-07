#!/usr/bin/env bash
set -x
cd /mnt/d/nyc-property-xgboost
/root/venv-nyc/bin/python - <<'PY'
import pandas as pd
df = pd.read_csv("data/output/experiment_results/zip_index_comparison.csv")
print(f"{'model':<15}{'fitur':>6}{'val MAE':>12}{'val R2':>8}{'test MAE':>12}{'test R2':>8}")
for r in df.itertuples():
    print(f"{r.model:<15}{r.n_features:>6}{r.validation_mae:>12,.0f}{r.validation_r2:>8.3f}"
          f"{r.test_mae:>12,.0f}{r.test_r2:>8.3f}")
print()
print(f"delta MAE (A-B) validation: {df.delta_mae_validation[0]:,.0f} "
      f"({df.improvement_pct_validation[0]:+.2f}%)")
print(f"delta MAE (A-B) test      : {df.delta_mae_test[0]:,.0f} "
      f"({df.improvement_pct_test[0]:+.2f}%)")
PY
