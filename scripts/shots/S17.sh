#!/usr/bin/env bash
set -x
cd /mnt/d/nyc-property-xgboost
/root/venv-nyc/bin/python - <<'PY'
import json
m = json.load(open("data/output/metrics/two_stage_test_metrics.json"))
print(f"=== TWO-STAGE FINAL TEST (n={m['test_rows']}) ===")
print(f"train: {m['train_rows']:,} ({m['n_train_low']:,} low / {m['n_train_high']:,} high)")
print(f"MAE  : {m['test_metrics']['mae']:>15,.2f} USD")
print(f"RMSE : {m['test_metrics']['rmse']:>15,.2f} USD")
print(f"R2   : {m['test_metrics']['r2']:>15.4f}")
print(f"MAPE : {m['test_metrics']['mape']:>15.4f}")
print(f"median AE: {m['test_metrics']['median_ae']:>11,.0f} USD")
print(f"classifier: AUC {m['classification']['auc']:.4f} | accuracy {m['classification']['accuracy']:.4f}")
print()
print("=== MAE per price band (test) ===")
for k, v in m["by_band"].items():
    print(f'{k:12s} n={v["n"]:>5} MAE={v["mae"]:>12,.0f} median={v["median_ae"]:>10,.0f}')
print()
print("=== reload check (4 artefacts from disk) ===")
for r in m["reload_check"]["predictions"][:3]:
    print(f'actual {r["actual"]:>12,.0f} -> pred {r["prediction"]:>12,.0f} (p_high={r["p_high"]:.4f})')
print("rows reloaded:", m["reload_check"]["rows"])
PY
