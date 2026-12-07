#!/usr/bin/env bash
set -x
cd /mnt/d/nyc-property-xgboost
/root/venv-nyc/bin/python - <<'PY'
import json
c = json.load(open("data/output/metrics/model_comparison.json"))
b, t = c["baseline"], c["two_stage"]
print(f"=== TEST COMPARISON (n={c['n_test']}) ===")
print(f'{"metric":10s} {"baseline":>11s} {"two-stage":>11s} {"delta":>10s}')
for k in ("mae", "rmse", "r2", "mape", "median_ae"):
    if k in ("mae", "rmse", "median_ae"):
        print(f'{k:10s} {b[k]:11,.0f} {t[k]:11,.0f} {b[k]-t[k]:+10,.0f}')
    else:
        print(f'{k:10s} {b[k]:11.4f} {t[k]:11.4f} {b[k]-t[k]:+10.4f}')
print(f'MAE improvement: {c["delta_pct"]:.2f}%')
print("\n=== MAE per price band ===")
for k, v in c["by_band"].items():
    print(f'{k:11s} n={v["n"]:>4} base={v["baseline_mae"]:>10,.0f} two={v["two_stage_mae"]:>10,.0f}')
PY
echo "== artefacts =="
du -sh models/two_stage
ls data/output/predictions/two_stage_test_predictions.parquet
echo "figures:"
ls results/figures | tr '\n' ' '
echo
