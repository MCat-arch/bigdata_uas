# NYC Property Valuation dengan Apache Spark & XGBoost

Estimasi `sale_price` properti NYC memakai `xgboost.spark.SparkXGBRegressor`
pada Spark DataFrame, dengan protokol tuning yang tidak menyentuh test set.

## Hasil singkat (test, 1x evaluasi)

Dua model disimpan: baseline satu tahap dan model dua tahap (classifier
>= 2 juta USD + regressor per segmen).

| metrik | baseline | dua tahap |
| --- | --- | --- |
| MAE | 294.691 USD | **286.455 USD** |
| RMSE | 984.221 USD | **917.717 USD** |
| R² | 0,5774 | **0,6326** |
| MAPE | 37,8% | **37,2%** |
| median AE | 133.237 USD | **130.801 USD** |

Dua tahap menurunkan MAE 8.235 USD (2,79%) dan menaikkan R² 0,055. Klasifikasi
tahap 1 mencapai AUC 0,9662 dan akurasi 0,9551 pada test. Perbaikan kecil ini
konsisten dengan validation (MAE 271.324 -> 268.443) dan tidak mengubah
keterbatasan utama: fitur yang tersedia tidak membedakan kualitas/luxury.

- Baseline: `models/final_xgboost_spark` + `models/final_preprocessing_pipeline`.
- Dua tahap: `models/two_stage/{preprocessor,classifier,regressor_low,regressor_high}`.
- Parameter regressor (dipakai kedua model): `n_estimators=363`, `max_depth=9`,
  `learning_rate=0,0151`, `min_child_weight=11`, `subsample=0,798`,
  `colsample_bytree=0,532`, `gamma=0,191`, `reg_alpha=2,988`,
  `reg_lambda=2,881`.

## Struktur

```
data/input/        dataset asli (tidak diubah)
data/interim/      data tervalidasi dan prepared (parquet)
data/output/       prediksi, metrik, hasil eksperimen
models/            model final + pipeline + model eksperimen
notebooks/         notebook per tahap (viewer hasil)
src/               seluruh kode pipeline
scripts/           setup environment
docs/              data contract, protokol, literatur, indeks screenshot
results/figures/   grafik PNG
results/logs/      log eksekusi + progress
results/reports/   laporan JSON/MD
screenshots/       bukti terminal aktual (S01–S18)
```

## Prasyarat

- Windows 10/11 dengan WSL2, atau Linux native.
- Ubuntu 24.04 di WSL, Python 3.12, OpenJDK 17.
- RAM minimal 8 GB, disk kosong ~2 GB untuk paket.

Environment yang dipakai: PySpark 3.5.3, XGBoost 2.1.4, pandas 3.1.2,
numpy 2.5.5, pyarrow 26.0.1, scikit-learn 1.9.1, matplotlib 3.11.2.

## Setup

```bash
wsl --install -d Ubuntu-24.04          # Windows, sekali saja
wsl -d Ubuntu-24.04 -u root -- bash scripts/setup_env.sh
```

`scripts/setup_env.sh` memasang JDK 17, membuat venv di `/root/venv-nyc`, dan
memasang paket. Versi yang terpasang ada di `requirements.txt` dan
`results/reports/environment_report.txt`.

## Dataset

Letakkan file di `data/input/nyc_housing_model_ready.csv` (sudah tersedia).
SHA256: `F50D7273408FE874011988C69B68251A872737BA2DFACD714EF63BCA3C80B2CB`.
Dataset tidak diubah; semua turunan ada di `data/interim/` dan `data/output/`.

## Eksekusi

```bash
P=/root/venv-nyc/bin/python
cd /mnt/d/nyc-property-xgboost
$P src/smoke_test.py
$P src/validate_input.py
$P src/preprocessing.py
$P src/train_xgboost.py --mode candidate-screening
$P src/train_xgboost.py --mode tune
$P src/train_xgboost.py --mode final
$P src/two_stage.py --mode validation
$P src/two_stage.py --mode final
$P src/two_stage.py --mode reload-check
$P src/compare_models.py
$P src/run_enrichment_experiment.py
$P src/enrichment_deepdive.py
$P src/run_zip_experiment.py
$P src/run_size_experiment.py
$P src/evaluate.py --mode reports
```

Semua skrip memakai path relatif terhadap root proyek dan membuat direktori
output sendiri.

## Output utama

| output | path |
| --- | --- |
| Validasi input | `results/reports/input_validation.{json,md}` |
| Laporan preprocessing | `results/reports/preprocessing_report.{json,md}` |
| Screening kandidat | `data/output/experiment_results/candidate_screening.csv` |
| Trial random search | `data/output/experiment_results/random_search_trials.csv` |
| Parameter final | `results/reports/final_params.json` |
| Metrik test | `data/output/metrics/final_test_metrics.json` |
| Prediksi test | `data/output/predictions/test_predictions.parquet` |
| Prediksi dua tahap | `data/output/predictions/two_stage_test_predictions.parquet` |
| Metrik dua tahap | `data/output/metrics/two_stage_test_metrics.json` |
| Banding model | `data/output/metrics/model_comparison.json`, `results/reports/model_comparison.md` |
| Uji enrichment | `results/reports/enrichment_review.md`, `enrichment_experiment.md`, `enrichment_deepdive.md` |
| Laporan dua tahap | `results/reports/two_stage_validation.md`, `two_stage_evaluation.md` |
| ZIP comparison | `data/output/experiment_results/zip_index_comparison.csv` |
| Size/runtime | `data/output/experiment_results/dataset_size_runtime*.csv` |
| Grafik | `results/figures/*.png` |
| Laporan teknis | `results/reports/technical_report.md` |
| Progres | `results/logs/implementation_progress.md` |

## Keterbatasan

- `zip_price_index_oof` tidak dapat direkonstruksi (tidak ada ZIP/tanggal
  mentah); audit hanya berbasis dokumentasi dan statistik.
- Manhattan hanya 237 baris, error test jauh lebih tinggi dari borough lain.
- Test memuat transaksi 46 juta USD yang mendominasi RMSE/R².
- Dua tahap hanya menurunkan MAE 2,79%; segmen < 500k dan >= 5 juta tetap
  sulit tanpa fitur eksternal (building class, year built, ZIP/koordinat).
- Spark local mode 4 core; bukan bukti skalabilitas cluster.

## Reproduksi

Seed 42 untuk split, sampling, dan XGBoost; parameter dan konfigurasi Spark
tersimpan di `results/reports/` dan `results/logs/spark_config_*.json`.
Protokol lengkap: `docs/experiment_protocol.md`.
