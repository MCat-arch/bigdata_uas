# Indeks Screenshot

Semua screenshot diambil dari jendela terminal PowerShell/WSL yang benar-benar
dijalankan pada 7 Desember 2026 (window capture, bukan gambar buatan). Setiap
baris menampilkan perintah aktual yang dieksekusi dan output aslinya.

| ID | Waktu (lokal) | Perintah | Tujuan bukti | Path | Status |
| --- | --- | --- | --- | --- | --- |
| S01 | 2026-12-07 10:56 | `bash scripts/shots/S01.sh` (uname, os-release, python3, java, nproc, free, df) | OS, Python, Java, CPU/RAM/disk | `screenshots/01_environment/S01_environment.png` | valid |
| S02 | 2026-12-07 10:59 | `bash scripts/shots/S02.sh` (versi python/pip venv, aktivasi) | venv aktif dan Python version | `screenshots/01_environment/S02_venv.png` | valid |
| S03 | 2026-12-07 11:01 | `bash scripts/shots/S03.sh` (pip check + versi paket) | pip check dan versi library | `screenshots/01_environment/S03_pip_check.png` | valid |
| S04 | 2026-12-07 11:00 | `bash scripts/shots/S04.sh` (SparkSession local[*]) | SparkSession berhasil | `screenshots/03_spark/S04_spark_session.png` | valid |
| S05 | 2026-12-07 11:01 | `python src/smoke_test.py` | SparkXGB import dan mini-fit | `screenshots/03_spark/S05_sparkxgb_minifit.png` | valid |
| S06 | 2026-12-07 11:02 | `bash scripts/shots/S06.sh` (file, row count, printSchema) | input file, row count, schema | `screenshots/02_input_validation/S06_input_schema.png` | valid |
| S07 | 2026-12-07 11:04 | `bash scripts/shots/S07.sh` (missing, duplikat, split, family, borough) | missing, duplicate, split count | `screenshots/02_input_validation/S07_missing_duplicates_split.png` | valid |
| S08 | 2026-12-07 11:04 | `bash scripts/shots/S08.sh` (prepared parquet + feature vector) | preprocessing dan feature vector | `screenshots/03_spark/S08_preprocessing_features.png` | valid |
| S09 | 2026-12-07 11:04 | `bash scripts/shots/S09.sh` (candidate_screening.json) | tiga kandidat dan validation metrics | `screenshots/04_training/S09_candidates_validation.png` | valid |
| S10 | 2026-12-07 11:05 | `bash scripts/shots/S10.sh` (log final + isi models/) | final training berhasil | `screenshots/04_training/S10_final_training.png` | valid |
| S11 | 2026-12-07 11:07 | `bash scripts/shots/S11.sh` (final_test_metrics.json) | MAE/RMSE/R2 test + per borough | `screenshots/05_evaluation/S11_test_metrics.png` | valid |
| S12 | 2026-12-07 11:07 | `bash scripts/shots/S12.sh` (du model, reload, prediksi 3 baris) | model dan predictions tersimpan + reload | `screenshots/05_evaluation/S12_model_predictions_saved.png` | valid |
| S13 | 2026-12-07 11:09 | `bash scripts/shots/S13.sh` (zip_index_comparison.csv) | hasil ZIP A vs B | `screenshots/06_experiments/S13_zip_comparison.png` | valid |
| S14 | 2026-12-07 11:09 | `bash scripts/shots/S14.sh` (dataset_size_runtime_summary.csv) | runtime 25/50/75/100% | `screenshots/06_experiments/S14_runtime.png` | valid |
| S15 | 2026-12-07 12:45 | `bash scripts/shots/S15.sh` (daftar data/output, models, figures) | daftar final output termasuk artefak dua tahap | `screenshots/06_experiments/S15_final_outputs.png` | valid |
| S16 | 2026-12-07 12:45 | `bash scripts/shots/S16.sh` (two_stage_validation.json) | baseline vs dua tahap di validation + AUC | `screenshots/07_two_stage/S16_two_stage_validation.png` | valid |
| S17 | 2026-12-07 12:45 | `bash scripts/shots/S17.sh` (two_stage_test_metrics.json) | metrik test dua tahap + per segmen + reload | `screenshots/07_two_stage/S17_two_stage_test.png` | valid |
| S18 | 2026-12-07 12:46 | `bash scripts/shots/S18.sh` (model_comparison.json + artefak) | perbandingan test dan daftar artefak | `screenshots/07_two_stage/S18_model_comparison.png` | valid |

Catatan:

- Tanggal file screenshot adalah 7 Desember 2026, konsisten dengan tanggal
  eksekusi pipeline.
- Skrip yang dijalankan ada di `scripts/shots/` sehingga bukti dapat diulang.
- Tidak ada token/password yang tampil pada screenshot.
