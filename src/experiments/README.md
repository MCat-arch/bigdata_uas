# `src/experiments/` — Eksperimen Terkontrol

Berisi eksperimen yang memakai parameter final yang sudah dibekukan
(`results/reports/final_params.json`). Tujuannya menjawab pertanyaan analitis
tanpa mengubah model final. Test set tidak dipakai untuk memilih model.

Urutan menjalankan: `run_enrichment_experiment.py` lalu
`enrichment_deepdive.py`; eksperimen ZIP dan ukuran data dapat dijalankan
terpisah.

---

## `run_zip_experiment.py`

**Input:**
- `data/interim/validated/nyc_housing_validated.parquet`
- `results/reports/final_params.json`
- `core/config.py` (`NUMERIC_FEATURES`, `NUMERIC_FEATURES_NO_ZIP`)

**Proses:**
- Melatih dua model dengan protokol identik: A tanpa `zip_price_index_oof`
  (8 fitur numerik) dan B dengan fitur tersebut (9 fitur numerik).
- Perbandingan utama memakai validation; test hanya dilaporkan sebagai konfirmasi.
- Melakukan audit statistik fitur ZIP: kuantil, korelasi Spearman terhadap
  target dan jarak, serta jumlah nilai unik.
- Menghitung selisih MAE validation/test dan menulis laporan + grafik.

**Output:**
- `data/output/experiment_results/zip_index_comparison.csv`
- `data/output/experiment_results/zip_index_audit.json`
- `results/reports/zip_index_experiment.md`
- `results/figures/zip_index_metrics.png`

```bash
python src/experiments/run_zip_experiment.py
```

---

## `run_size_experiment.py`

**Input:**
- `data/interim/validated/nyc_housing_validated.parquet`
- `results/reports/final_params.json`
- `core/config.py` (`SIZE_FRACTIONS` 25/50/75/100%, `SIZE_REPEATS` 3, `SEED`)

**Proses:**
- Mengambil subset train secara deterministik dan bertingkat per borough untuk
  setiap fraksi, lalu mengulang 3 kali dengan seed berbeda.
- Me-fit ulang preprocessing dan XGBoost pada setiap subset, sehingga runtime
  mencerminkan biaya sebenarnya.
- Mengukur waktu preprocessing, training, total, serta MAE/RMSE/R² pada test
  tetap (subset 100% membuat validation in-sample).
- Merangkum mean ± std per fraksi, mencatat resource host/Spark, dan membuat
  grafik runtime serta MAE terhadap ukuran data.

**Output:**
- `data/output/experiment_results/dataset_size_runtime.csv`
- `data/output/experiment_results/dataset_size_runtime_summary.csv`
- `data/output/experiment_results/dataset_size_environment.json`
- `results/reports/dataset_size_experiment.md`
- `results/figures/dataset_size_runtime.png`
- `results/figures/dataset_size_metrics.png`

```bash
python src/experiments/run_size_experiment.py
```

---

## `run_enrichment_experiment.py`

**Input:**
- `data/processed/sales_pluto_merged/sales_pluto_merged.csv` (data mentah 61 kolom)
- `data/input/nyc_housing_model_ready.csv` (11 kolom, untuk split dan target)
- `core/config.py`

**Proses:**
- Menyejajarkan baris mentah dan model-ready, memverifikasi harga, lalu
  mereproduksi `data_split` dari BBL dengan `GroupShuffleSplit` seed 42.
- Membagi train menjadi train-core 85% dan validation 15% (seed 42).
- Membandingkan baseline 9 fitur dengan 10 varian yang menambah kelompok fitur
  (building class, zoning, NTA, community board, council district, fitur fisik
  PLUTO, dan snapshot unit 2026 yang bersifat leaky/diagnostik).
- Memakai preprocessing dan hyperparameter XGBoost yang sama untuk semua varian;
  test tidak disentuh.
- Menghitung MAE/RMSE/R²/MAPE/median AE, selisih terhadap baseline, dan
  menulis tabel + grafik.

**Output:**
- `data/output/experiment_results/enrichment_holdout.csv`
- `results/reports/enrichment_experiment.json`
- `results/reports/enrichment_experiment.md`
- `results/figures/enrichment_delta.png`

```bash
python src/experiments/run_enrichment_experiment.py --mode holdout
```

---

## `enrichment_deepdive.py`

**Input:**
- Keluaran dan fungsi dari `run_enrichment_experiment.py`
  (`PARAMS`, `SPECS`, `build_matrix`, `load_aligned`, `score`)

**Proses:**
- Menguji ulang enam varian terpilih dengan bootstrap 2.000 resample untuk
  interval kepercayaan 95% selisih MAE.
- Menjalankan 5-fold CV pada seluruh train dan menghitung metrik per segmen
  harga/borough.
- Menghitung importance fitur gabungan untuk varian
  `bldg_class+zoning+nta`.
- Menulis laporan robustness dan grafik error bar bootstrap.

**Output:**
- `results/reports/enrichment_deepdive.json`
- `results/reports/enrichment_deepdive.md`
- `results/figures/enrichment_bootstrap.png`

```bash
python src/experiments/enrichment_deepdive.py
```

> Catatan: hasil varian `units_2026_snapshot_leaky` hanya diagnostik karena
> fitur unit berasal dari snapshot PLUTO 2026, setelah transaksi 2025.
