#!/usr/bin/env bash
set -x
cd /mnt/d/nyc-property-xgboost
/root/venv-nyc/bin/python - <<'PY'
import pandas as pd
s = pd.read_csv("data/output/experiment_results/dataset_size_runtime_summary.csv")
print(f"{'frac':>5}{'rows':>8}{'preproc (s)':>20}{'training (s)':>22}{'test MAE':>12}{'test R2':>9}")
for r in s.itertuples():
    print(f"{r.fraction:>5.2f}{r.train_rows:>8,.0f}"
          f"{r.preprocessing_mean:>12.2f} +/- {r.preprocessing_std:>4.2f}"
          f"{r.training_mean:>14.2f} +/- {r.training_std:>4.2f}"
          f"{r.mae_mean:>12,.0f}{r.r2_mean:>9.4f}")
PY
