# `src/core/` — Modul Inti

Berisi konfigurasi, pembuatan SparkSession, dan pipeline preprocessing yang
dipakai bersama oleh modeling, evaluation, dan experiments.

---

## `config.py`

**Input:** tidak ada (nilai konstanta di dalam file).

**Proses:**
- Menentukan `PROJECT_ROOT` dari lokasi file (`parents[2]`), lalu menurunkan
  seluruh path: `data/` (termasuk `clean/`, `processed/`, `interim/`, `output/`),
  `models/`, `results/`, `docs/`, `screenshots/`.
- Mendefinisikan target `sale_price`, kolom split `data_split`, 8 fitur numerik,
  1 fitur kategorikal (`borough_name`), dan pemetaan `family_type` 1/2/3.
- Menyimpan ruang pencarian hyperparameter (`SEARCH_SPACE`), kandidat screening
  (A/B/C), jumlah trial (15), fraksi ukuran data (25/50/75/100%), dan konfigurasi
  Spark (`local[*]`, driver 5 GB, 8 shuffle partition).
- Menyediakan `local_uri(path)` untuk URI `file://` dan `ensure_dirs()` untuk
  membuat seluruh direktori output.

**Output:** objek path dan konstanta yang diimpor modul lain; direktori output
dibuat saat `ensure_dirs()` dipanggil.

---

## `spark_session.py`

**Input:** `app_name` (opsional), `master` (default `local[*]`), dan konfigurasi
dari `core/config.py`.

**Proses:**
- Mengisi `JAVA_HOME` bila belum ada dengan mencari JDK 17 di lokasi umum.
- Menetapkan `PYSPARK_PYTHON` dan `PYSPARK_DRIVER_PYTHON` ke interpreter aktif.
- Membuat atau mengambil `SparkSession` dengan driver memory 5 GB, 8 shuffle
  partition, Arrow enabled, dan zona waktu UTC.
- Menyediakan `spark_config_report(spark)` untuk merekam konfigurasi aktual.

**Output:** `SparkSession` aktif dan dictionary laporan konfigurasi (versi Spark,
master, parallelism, shuffle partition, driver memory).

---

## `preprocessing.py`

**Input:**
- `data/interim/validated/nyc_housing_validated.parquet`
- `core/config.py` (`NUMERIC_FEATURES`, `CATEGORICAL_FEATURES`, `SEED`,
  `VALIDATION_FRACTION`)

**Proses:**
- Memfilter `data_split == "train"`, lalu membagi train menjadi train-core 85%
  dan validation 15% dengan `randomSplit(seed=42)`.
- Membangun `Pipeline`: `Imputer(strategy="median")` untuk 8 fitur numerik,
  `StringIndexer(handleInvalid="keep")` + `OneHotEncoder(dropLast=False)` untuk
  `borough_name`, lalu `VectorAssembler` menjadi kolom `features`.
- Pipeline **hanya di-fit pada train-core**; validation dan test hanya
  ditransform, sehingga tidak ada kebocoran imputasi/encoding.
- `family_type` dibiarkan ordinal 1/2/3 tanpa one-hot.
- Menyimpan model pipeline dan laporan median imputasi, label borough, urutan
  fitur, serta ukuran vektor (14 elemen).

**Output:**
- `data/interim/prepared/train_core/`, `validation/`, `test/` (Parquet: `features`,
  `sale_price`, `data_split`, `borough_name`, `zip_price_index_oof`)
- `models/preprocessing_pipeline/`
- `results/reports/preprocessing_report.json`
- `results/reports/preprocessing_report.md`

Fungsi `fit_and_transform(spark, numeric_features=None)` juga dipakai langsung
oleh `train_xgboost.py`, `two_stage.py`, dan eksperimen; fungsi ini mengembalikan
DataFrame yang sudah ditransform serta jumlah baris per split.
