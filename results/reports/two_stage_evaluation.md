# Two-Stage Model — Final Test Evaluation

Generated (UTC): 2026-12-07T05:39:53+00:00

- Ambang: 2,000,000 USD; train 15,556 baris (14,360 low / 1,196 high), test 3,873 baris.
- Klasifikasi: AUC 0.9662, akurasi 0.9551.
- Waktu: preprocessing 9.6s; classifier 23.1s; regressor low 18.9s; high 12.6s.

## Metrik test

| metrik | test | train |
| --- | --- | --- |
| MAE | 286,455.4781 | 216,598.1031 |
| RMSE | 917,716.7673 | 497,287.2163 |
| R2 | 0.6326 | 0.8234 |
| MAPE | 0.3716 | 0.4014 |
| median AE (USD) | 130,801 | 111,379 |

## MAE per segmen harga (test)

| segmen | n | MAE | median AE |
| --- | --- | --- | --- |
| 1_<500k | 321 | 396,148 | 312,777 |
| 2_500k-2M | 3246 | 166,765 | 108,091 |
| 3_2M-5M | 251 | 845,635 | 650,594 |
| 4_>=5M | 55 | 4,158,277 | 2,762,652 |

## MAE per borough (test)

| borough | n | MAE | RMSE |
| --- | --- | --- | --- |
| Brooklyn | 1120 | 427,790 | 851,053 |
| Staten Island | 683 | 128,676 | 205,148 |
| Manhattan | 46 | 3,533,278 | 6,898,867 |
| Queens | 1614 | 192,931 | 358,532 |
| Bronx | 410 | 167,098 | 247,392 |

## Artefak
- Pipeline: `/mnt/d/nyc-property-xgboost/models/two_stage/preprocessor`
- Classifier: `/mnt/d/nyc-property-xgboost/models/two_stage/classifier`
- Regressor low: `/mnt/d/nyc-property-xgboost/models/two_stage/regressor_low`
- Regressor high: `/mnt/d/nyc-property-xgboost/models/two_stage/regressor_high`
- Prediksi test: `/mnt/d/nyc-property-xgboost/data/output/predictions/two_stage_test_predictions.parquet`

## Catatan
- Test dievaluasi sekali setelah konfigurasi dua tahap dibekukan dari validation.
- Prediksi akhir memakai nilai harapan p(high)*high + (1-p)*low, bukan label keras.
