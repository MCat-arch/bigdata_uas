# Final Model & Test Evaluation

Generated (UTC): 2026-12-07T03:34:26+00:00

## Konfigurasi final
- n_estimators: 363, max_depth: 9, learning_rate: 0.0151
- min_child_weight: 11, subsample: 0.798, colsample_bytree: 0.532
- gamma: 0.191, reg_alpha: 2.988, reg_lambda: 2.881
- Objective: reg:squarederror; seed 42; num_workers 4 (local[*])

## Data
- Train (fit penuh): 15,556 baris
- Test (evaluasi sekali): 3,873 baris
- Preprocessing: 9.9s; training: 27.4s

## Metrik test

| metrik | test | train |
| --- | --- | --- |
| MAE | 294,690.5980 | 236,272.1670 |
| RMSE | 984,221.4188 | 504,313.8060 |
| R2 | 0.5774 | 0.8184 |
| MAPE | 0.3778 | 0.4416 |

Model: `/mnt/d/nyc-property-xgboost/models/final_xgboost_spark`
Pipeline: `/mnt/d/nyc-property-xgboost/models/final_preprocessing_pipeline`
Prediksi: `/mnt/d/nyc-property-xgboost/data/output/predictions/test_predictions.parquet`
