# Baseline Spark MLlib

Generated (UTC): 2026-12-08T18:21:26+00:00  
Data: `hdfs://localhost:9000/nyc-property/processed/xgboost_model_input` (Parquet HDFS), 19,429 baris  
Split: train 15,556 / test 3,873 (sama dengan tahap XGBoost)
Input lokal yang di-stage: `data/interim/validated/nyc_housing_validated.parquet`  
Verifikasi staging: salinan HDFS identik dua arah pada seluruh fitur, target, dan split.

## Hasil test

| model | MAE | RMSE | R² | MAPE | Median AE | waktu latih |
| --- | --- | --- | --- | --- | --- | --- |
| xgboost_baseline | 294,691 | 984,221 | 0.5774 | 37.78% | 133,237 | - s |
| xgboost_two_stage | 286,455 | 917,717 | 0.6326 | 37.16% | 130,801 | - s |
| mllib_linear_regression | 366,537 | 1,081,023 | 0.4901 | 46.39% | 202,268 | 10.57 s |
| mllib_gbt_regressor | 320,436 | 1,019,131 | 0.5469 | 40.09% | 149,174 | 46.9 s |

Catatan: MAPE XGBoost disimpan sebagai fraksi (0,3778) dan MLlib sebagai persen (37,78); keduanya ditampilkan dalam persen.

## Fitur dan kesetaraan dengan XGBoost

- Numerik: gross_square_feet, numfloors, property_age, lotarea, zip_price_index_oof, dist_midtown_km, dist_wall_street_km, family_type
- Kategorikal: borough_name (StringIndexer + OneHotEncoder)
- `family_type` dipetakan 1/2/3 seperti pada `src/preprocessing.py`.
- Pipeline preprocessing di-fit hanya pada train, lalu diterapkan ke test.
- Dataset `model_ready_candidate` dari ETL mentah tidak dipakai karena nilai `zip_price_index_oof`-nya berbeda dari input XGBoost; input validasi XGBoost disalin persis ke HDFS sebelum training.

## Feature importance GBT

| fitur | importance |
| --- | --- |
| lotarea | 0.2435 |
| dist_wall_street_km | 0.1470 |
| property_age | 0.1224 |
| gross_square_feet | 0.1217 |
| zip_price_index_oof | 0.0807 |
| family_type | 0.0705 |
| dist_midtown_km | 0.0634 |
| borough_ohe_4 | 0.0614 |
| numfloors | 0.0422 |
| borough_ohe_1 | 0.0384 |

## Interpretasi

- Baseline MLlib membuktikan rantai HDFS → Spark → MLlib berjalan end-to-end.
- Selisih terhadap XGBoost menunjukkan nilai tambah gradient boosting dibanding model linier dan GBT bawaan MLlib pada data ini.
- RMSE tetap didominasi transaksi ekstrem; MAE lebih mewakili galat tipikal.

Grafik: `results/figures/mllib_vs_xgboost.png`  
Prediksi HDFS: `hdfs://localhost:9000/nyc-property/analytics/mllib_baseline_predictions`  
Model: `models/mllib_baseline/`
