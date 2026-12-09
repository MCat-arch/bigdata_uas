# `src/notebooks/` — Notebook Pendamping

Enam notebook ini mendokumentasikan alur analisis dan menampilkan hasil yang
sudah dihitung oleh skrip di folder lain. Notebook **tidak menjalankan Spark
sendiri**; sel yang membutuhkan data menjalankan perintah `python src/...` atau
membaca artefak hasil.

Setiap notebook mencari root proyek secara otomatis (naik dari direktori kerja
sampai menemukan folder `data/` dan `src/`), sehingga dapat dibuka dari VS Code
maupun Jupyter tanpa hardcode path.

| Notebook | Fokus | Perintah/artefak utama |
| --- | --- | --- |
| `01_environment_and_data_validation.ipynb` | Cek environment dan validasi input | `src/diagnostics/smoke_test.py`, `src/preparation/validate_input.py` |
| `02_preprocessing_and_split.ipynb` | Pipeline preprocessing dan pembagian data | `src/core/preprocessing.py` |
| `03_hyperparameter_candidates.ipynb` | Screening kandidat dan tuning | `src/modeling/train_xgboost.py --mode candidate-screening/tune` |
| `04_final_training_and_test_evaluation.ipynb` | Training final dan evaluasi test | `src/modeling/train_xgboost.py --mode final`, `src/evaluation/evaluate.py` |
| `05_experiment_zip_index.ipynb` | Ablasi fitur ZIP price index | `src/experiments/run_zip_experiment.py` |
| `06_experiment_dataset_size.ipynb` | Ukuran dataset dan runtime | `src/experiments/run_size_experiment.py` |

---

## `01_environment_and_data_validation.ipynb`

**Input:** `data/input/nyc_housing_model_ready.csv` dan environment Python.

**Proses:** Menjalankan smoke test Spark/XGBoost, lalu validasi input dan
menampilkan laporan kolom, missing value, duplikasi, sebaran split, serta
statistik deskriptif.

**Output:** Tampilan laporan; artefak sebenarnya ditulis ke
`results/reports/input_validation.{json,md}` dan
`results/logs/smoke_test.log`.

---

## `02_preprocessing_and_split.ipynb`

**Input:** `data/interim/validated/nyc_housing_validated.parquet`.

**Proses:** Menjalankan preprocessing dan menampilkan jumlah baris
train-core/validation/test, median imputasi, label borough, dan ukuran vektor
fitur.

**Output:** `data/interim/prepared/*`, `models/preprocessing_pipeline/`, dan
`results/reports/preprocessing_report.{json,md}`.

---

## `03_hyperparameter_candidates.ipynb`

**Input:** Data train-core/validation hasil preprocessing.

**Proses:** Menampilkan hasil screening kandidat A/B/C dan tuning 15 trial;
memilih konfigurasi berdasarkan validation, bukan test.

**Output:** `results/reports/candidate_screening.*`,
`results/reports/tuning_trials.*`, dan `results/reports/final_params.json`.

---

## `04_final_training_and_test_evaluation.ipynb`

**Input:** Parameter final dan data test.

**Proses:** Menjalankan training final sekali, lalu evaluasi test (metrik,
per borough, reload check, grafik).

**Output:** `models/final_xgboost_spark/`,
`data/output/metrics/final_test_metrics.json`, dan
`results/reports/evaluation_summary.md`.

---

## `05_experiment_zip_index.ipynb`

**Input:** `results/reports/final_params.json` dan dataset tervalidasi.

**Proses:** Menjalankan eksperimen A (tanpa ZIP index) vs B (dengan ZIP index)
dan menampilkan hasil validation/test beserta audit statistik fitur.

**Output:** `data/output/experiment_results/zip_index_comparison.csv`,
`results/reports/zip_index_experiment.md`, dan
`results/figures/zip_index_metrics.png`.

---

## `06_experiment_dataset_size.ipynb`

**Input:** Data train dan parameter final.

**Proses:** Menjalankan eksperimen fraksi 25/50/75/100% dengan 3 ulangan,
menampilkan runtime dan metrik test, serta ringkasan mean ± std.

**Output:** `data/output/experiment_results/dataset_size_runtime*.csv`,
`results/reports/dataset_size_experiment.md`, dan grafik terkait.

> Notebook hanya membaca/menampilkan; perhitungan berat tetap dilakukan skrip
> agar reproducible dan tidak bergantung pada state kernel.
