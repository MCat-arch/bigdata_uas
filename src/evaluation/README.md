# `src/evaluation/` — Evaluasi Model

Berisi dua skrip evaluasi yang **tidak melatih ulang model**. Keduanya membaca
prediksi atau model yang sudah tersimpan, sehingga aman dijalankan berulang
tanpa mengubah hasil pemilihan model.

> Skrip di folder ini membutuhkan artefak dari tahap modeling:
> `models/final_preprocessing_pipeline/`, `models/final_xgboost_spark/`,
> `data/output/predictions/test_predictions.parquet`, dan
> `data/output/metrics/final_test_metrics.json`. Semua artefak tersebut sudah
> disertakan di bundle; jalankan dengan dependensi Spark/XGBoost yang sesuai
> (misalnya container Docker).

---

## `compare_models.py`

**Input:**
- `data/output/predictions/test_predictions.parquet` (prediksi baseline)
- `data/output/predictions/two_stage_test_predictions.parquet` (prediksi dua tahap)
- `core/config.py` (`PREDICTIONS_DIR`, `METRICS_DIR`, `REPORTS_DIR`, `FIGURES_DIR`)

**Proses:**
- Memastikan urutan baris dan target `sale_price` identik pada kedua file.
- Menghitung MAE, RMSE, R², MAPE, dan median absolute error untuk kedua model.
- Memecah metrik per segmen harga (`<500k`, `500k–2M`, `2M–5M`, `≥5M`) dan per
  borough.
- Menulis ringkasan JSON, laporan Markdown, dan grafik batang MAE per segmen.

**Output:**
- `data/output/metrics/model_comparison.json`
- `results/reports/model_comparison.md`
- `results/figures/two_stage_vs_baseline.png`

Jalankan dari root proyek:

```bash
python src/evaluation/compare_models.py
```

---

## `evaluate.py`

**Input:**
- `models/final_preprocessing_pipeline/` dan `models/final_xgboost_spark/`
- `data/interim/validated/nyc_housing_validated.parquet` (5 baris test untuk
  reload check)
- `data/output/predictions/test_predictions.parquet`
- `data/output/metrics/final_test_metrics.json`
- `core/config.py`, `core/spark_session.py`

**Proses:**
- Memuat ulang `PipelineModel` dan `SparkXGBRegressorModel` dari disk, lalu
  memprediksi 5 baris test sebagai bukti model dapat dipakai kembali.
- Membaca prediksi test yang sudah tersimpan dan menghitung metrik per borough.
- Membuat tiga grafik: actual vs predicted, distribusi residual, dan MAE per
  borough.
- Memperbarui metrik final dengan metrik per borough, hasil reload check,
  jumlah baris test, catatan RMSE/R², dan timestamp.
- Menulis ringkasan evaluasi Markdown.

**Output:**
- `data/output/metrics/final_test_metrics.json` (diperbarui)
- `data/output/metrics/test_metrics_by_borough.csv`
- `results/figures/actual_vs_predicted.png`
- `results/figures/residual_distribution.png`
- `results/figures/error_by_borough.png`
- `results/reports/evaluation_summary.md`

Jalankan dari root proyek:

```bash
python src/evaluation/evaluate.py --mode reports
```

Test hanya dievaluasi sekali setelah hyperparameter dibekukan; skrip ini tidak
melakukan fitting atau pemilihan model.
