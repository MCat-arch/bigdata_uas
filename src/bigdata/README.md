# `src/bigdata/` — ETL Big Data (HDFS + Spark) dan Baseline MLlib

Jalur ini mengolah CSV mentah berukuran besar melalui HDFS dan Spark, terpisah
dari jalur pemodelan XGBoost di folder induk. Konfigurasi path dan aturan
bisnis ada di `bigdata/config.py` (bukan `core/config.py`). Seluruh modul
memakai import relatif paket, sehingga harus dijalankan sebagai modul dari
dalam `src/`:

```bash
cd src
PYTHONPATH=$PWD python -m bigdata.run_pipeline
PYTHONPATH=$PWD python -m bigdata.train_mllib
```

Prasyarat: kontainer Docker aktif, HDFS berjalan di `hdfs://localhost:9000`,
dan CSV mentah sudah diunggah ke HDFS (lihat `scripts/setup_hdfs.sh`).

Urutan tahap: **ingest/profile -> clean -> join -> features -> (EDA) ->
validasi vs referensi -> baseline MLlib**.

| Modul | Tahap |
| --- | --- |
| `ingest_profile.py` | Baca CSV mentah dari HDFS + profiling |
| `clean_sales.py` | Pembersihan NYC Property Sales |
| `clean_pluto.py` | Pembersihan PLUTO 26v2 |
| `integrate_sales_pluto.py` | Join Sales x PLUTO pada BBL |
| `build_features.py` | Feature engineering, split, ZIP index OOF |
| `run_eda.py` | EDA dataset curated |
| `validate_outputs.py` | Bandingkan output dengan data referensi |
| `train_mllib.py` | Baseline Spark MLlib (Linear & GBT) |
| `run_pipeline.py` | Orkestrasi ingest sampai features |
| `spark_session.py` | SparkSession dengan `fs.defaultFS = HDFS` |
| `config.py` | Path lokal/HDFS dan aturan cleaning |

---

## `ingest_profile.py`

**Input:** `HDFS_RAW_SALES` dan `HDFS_RAW_PLUTO` (semua kolom dibaca sebagai
string; `row_order` ditambahkan pada Sales).

**Proses:** Menghitung jumlah baris/kolom, missing value, nilai unik, dan
contoh nilai per kolom; memvalidasi header terhadap skema eksplisit agar
identifier seperti BBL tidak kehilangan nol di depan.

**Output:** `results/bigdata/reports/profiling.json`.

---

## `clean_sales.py`

**Input:** DataFrame Sales mentah dan PLUTO mentah (untuk resolusi BBL).

**Proses:** Trim seluruh kolom; filter tahun 2025, kategori 1/2/3 family, dan
harga minimum; flag outlier log-IQR; pilih BBL bawaan vs bentukan dengan
bantuan alamat PLUTO; deduplikasi; normalisasi nilai 0/tahun tidak masuk akal;
mencatat setiap langkah penyaringan.

**Output:** DataFrame bersih + log langkah; ditulis oleh `run_pipeline.py` ke
`HDFS_SALES_CLEAN` dan `data/processed/sales_clean/sales_clean.csv`.

---

## `clean_pluto.py`

**Input:** DataFrame PLUTO mentah (26 kolom relevan).

**Proses:** Normalisasi BBL 10 digit, cast numerik, ubah 0 menjadi null pada
kolom luas/lantai/tahun, buang `yearbuilt` di luar 1700–2026, dan pilih satu
baris per BBL berdasarkan jumlah kolom terisi.

**Output:** DataFrame PLUTO bersih + log; ditulis ke `HDFS_PLUTO_CLEAN` dan
`data/processed/pluto_clean/pluto_clean.csv`.

---

## `integrate_sales_pluto.py`

**Input:** Sales bersih dan PLUTO bersih.

**Proses:** `LEFT JOIN` many-to-one pada `bbl`; mengganti nama kolom yang
bentrok dengan sufiks `_pluto`; mengisi kolom PLUTO yang kosong dari kolom
Sales; memverifikasi tidak ada row explosion dan mencatat match rate.

**Output:** DataFrame gabungan + log join; ditulis ke `HDFS_MERGED` dan
`data/processed/sales_pluto_merged/sales_pluto_merged.csv` (61 kolom).

---

## `build_features.py`

**Input:** DataFrame gabungan hasil join (dikonversi ke Pandas, urutan baris
dipulihkan dari `row_order` + `sale_date`).

**Proses:** Menurunkan `property_age`, jarak haversine ke Midtown dan Wall
Street, `family_type` ordinal, serta `zip_price_index_oof` (median harga ZIP
out-of-fold, minimum 30 transaksi, fallback median borough); membentuk
`data_split` dengan `GroupShuffleSplit` 80/20 berdasarkan BBL (seed 42).

**Output:** `data/processed/model_ready_candidate/model_ready_candidate.csv`
dan `HDFS_MODEL_READY`; log feature engineering masuk ke
`results/bigdata/logs/pipeline_run.json`.

> `model_ready_candidate.csv` adalah kandidat hasil pipeline. Dataset yang
> dipakai jalur pemodelan adalah `data/input/nyc_housing_model_ready.csv`;
> keduanya hanya berbeda pada kolom `zip_price_index_oof` (13.953 baris) dan
> memakai `data_split` yang sama.

---

## `run_eda.py`

**Input:** Dataset curated dari `HDFS_MERGED` (19.429 baris).

**Proses:** Menghitung statistik harga per borough/family/building class,
korelasi Spearman, VIF, eta-squared, dan batas outlier log-IQR; membuat enam
kelompok grafik.

**Output:**
- `results/bigdata/reports/eda_metrics.json`
- `results/bigdata/reports/eda_report.md`
- `results/bigdata/figures/*.png`
- `results/bigdata/logs/eda_execution.json`

Dijalankan dari root proyek melalui `python scripts/run_bigdata_eda.py`.

---

## `validate_outputs.py`

**Input:** `data/clean/*.csv` dan `data/input/nyc_housing_model_ready.csv`
sebagai referensi; output pipeline di `data/processed/`.

**Proses:** Menyelaraskan baris dengan kunci (`bbl`, `sale_date`, `sale_price`,
`address`, `apartment_number`), lalu membandingkan nilai numerik (toleransi
1e-6) dan teks (persis); mencatat kolom hilang/tambahan dan contoh perbedaan.

**Output:**
- `results/bigdata/reports/discrepancy_report.json`
- `results/bigdata/reports/discrepancy_report.md`

Dijalankan melalui `python scripts/run_bigdata_validation.py`.

---

## `train_mllib.py`

**Input:** `data/interim/validated/nyc_housing_validated.parquet`, disalin ke
`HDFS_XGBOOST_MODEL_INPUT` agar dilatih dari HDFS.

**Proses:** Preprocessing Spark yang sama dengan jalur XGBoost
(`Imputer(median)` + `StringIndexer` + `OneHotEncoder` + `VectorAssembler`),
lalu melatih `LinearRegression` dan `GBTRegressor`; mengevaluasi pada test dan
membandingkan dengan metrik XGBoost yang sudah ada.

**Output:**
- `models/mllib_baseline/{linear, gbt}/`
- `data/output/metrics/mllib_baseline_test_metrics.json`
- `data/output/predictions/mllib_baseline_test_predictions.parquet`
- `results/bigdata/reports/mllib_baseline.json`
- `results/bigdata/reports/mllib_baseline.md`
- `results/figures/mllib_vs_xgboost.png`

---

## `run_pipeline.py`

**Input:** CSV mentah di HDFS; opsi `--skip-profile` untuk memakai
`profiling.json` yang sudah ada.

**Proses:** Menjalankan berurutan profiling -> clean PLUTO -> clean Sales ->
join -> feature engineering; menulis CSV satu file lewat `coalesce(1)` dan
parquet ke HDFS; mencatat waktu tiap tahap dan status akhir.

**Output:** seluruh output `data/processed/`, `HDFS_*`, dan
`results/bigdata/logs/pipeline_run.json`.

---

## `spark_session.py` dan `config.py`

**Input:** environment (`JAVA_HOME`, `PYSPARK_PYTHON`) dan konstanta proyek.

**Proses:** `spark_session.py` membuat Spark local mode 4 GB dengan
`fs.defaultFS = hdfs://localhost:9000`; `config.py` menurunkan seluruh path
lokal dari `parents[2]` dan mendefinisikan path HDFS, aturan cleaning, serta
daftar kolom.

**Output:** `SparkSession` aktif + laporan konfigurasi; objek path/konstanta
yang diimpor modul Big Data.
