# `src/modeling/` — Pelatihan Model

## `train_xgboost.py`

Model baseline satu tahap memakai `xgboost.spark.SparkXGBRegressor` pada Spark
DataFrame. Tuning hanya menyentuh train-core dan validation; test hanya dibaca
pada mode `final`.

**Input:**
- `data/interim/validated/nyc_housing_validated.parquet` (lewat
  `core.preprocessing.fit_and_transform`)
- `core/config.py`: `SCREENING_CANDIDATES`, `SEARCH_SPACE`, `N_RANDOM_TRIALS`,
  `NUMERIC_FEATURES`, `SEED`
- `results/reports/tuning_trials.json` dan `candidate_screening.json` (bila sudah
  ada, untuk memilih parameter final)

**Proses:**
- `--mode candidate-screening`: melatih 3 kandidat (A/B/C) pada train-core,
  mengevaluasi MAE/RMSE/R²/MAPE di validation, mengurutkan berdasarkan MAE.
- `--mode tune`: 15 trial random search; `learning_rate` diambil log-uniform,
  parameter lain uniform/integer; setiap trial dievaluasi di validation.
- `--mode final`: memilih parameter terbaik (trial, fallback screening), fit
  ulang preprocessing pada **seluruh train**, melatih model final, lalu
  mengevaluasi test satu kali. Menyimpan model, pipeline, prediksi, dan metrik.

**Output:**
- `data/output/experiment_results/candidate_screening.csv`
- `results/reports/candidate_screening.json`
- `data/output/experiment_results/random_search_trials.csv`
- `results/reports/tuning_trials.json`
- `results/reports/final_params.json`
- `models/final_xgboost_spark/`
- `models/final_preprocessing_pipeline/`
- `data/output/predictions/test_predictions.parquet`
- `data/output/metrics/final_test_metrics.json`
- `results/reports/final_evaluation.md`
- `results/logs/spark_config_<mode>.json`

---

## `two_stage.py`

Model dua tahap: classifier `sale_price >= 2.000.000` + dua regressor terpisah
untuk segmen bawah dan atas. Prediksi akhir adalah nilai harapan
`p(high) * pred_high + (1 - p) * pred_low`.

**Input:**
- `data/interim/validated/nyc_housing_validated.parquet`
- Parameter regressor dari `train_xgboost._chosen_params()`
- `CLASSIFIER_PARAMS` (300 pohon, depth 6, learning rate 0,03) dan ambang
  2.000.000 USD

**Proses:**
- `--mode validation`: melatih baseline satu tahap dan model dua tahap pada
  train-core, membandingkan MAE/RMSE/R²/MAPE/median AE di validation, termasuk
  MAE per segmen harga dan metrik klasifikasi (AUC, akurasi). Test tidak dibaca.
- `--mode final`: fit preprocessing pada seluruh train, melatih classifier dan
  dua regressor, mengevaluasi test sekali, menyimpan prediksi + metrik per
  segmen/borough, dan membuat tiga grafik.
- `--mode reload-check`: memuat ulang empat artefak dari disk dan memprediksi
  5 baris test untuk membuktikan model dapat dipakai kembali.

**Output:**
- `results/reports/two_stage_validation.json` + `.md`
- `data/output/metrics/two_stage_test_metrics.json`
- `data/output/predictions/two_stage_test_predictions.parquet`
- `models/two_stage/{preprocessor,classifier,regressor_low,regressor_high}/`
- `results/reports/two_stage_evaluation.md`
- `results/figures/two_stage_actual_vs_predicted.png`
- `results/figures/two_stage_error_by_band.png`
- `results/figures/two_stage_residual_distribution.png`
