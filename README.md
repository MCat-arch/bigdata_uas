# NYC Property Valuation — HDFS, Apache Spark, dan XGBoost

Estimasi harga jual (`sale_price`) properti residensial 1/2/3 family di New York
City untuk transaksi tahun 2025. Pipeline ETL berjalan di atas **HDFS** dengan
**Apache Spark**, pemodelan memakai **`xgboost.spark.SparkXGBRegressor`** di dalam
Spark ML Pipeline, dan **Spark MLlib** dipakai sebagai baseline pembanding.

- **19.429** transaksi siap model (dari 84.693 transaksi mentah)
- **14 fitur** hasil preprocessing (8 numerik + borough one-hot)
- **Split per BBL** 15.556 train / 3.873 test, tanpa kebocoran grup
- **Hasil terbaik:** XGBoost dua tahap, MAE **286.455 USD** pada test

---

## 1. Hasil utama

Test set berisi 3.873 transaksi dan hanya dievaluasi **sekali** setelah
hyperparameter dibekukan.

| Model | MAE (USD) | RMSE (USD) | R² | MAPE | Median AE (USD) |
| --- | ---: | ---: | ---: | ---: | ---: |
| XGBoost baseline (satu tahap) | 294.691 | 984.221 | 0,5774 | 37,78% | 133.237 |
| **XGBoost dua tahap** | **286.455** | **917.717** | **0,6326** | **37,16%** | **130.801** |
| Spark MLlib GBTRegressor | 320.436 | 1.019.131 | 0,5469 | 40,09% | 149.174 |
| Spark MLlib LinearRegression | 366.537 | 1.081.023 | 0,4901 | 46,39% | 202.268 |

Model dua tahap memakai ambang **2.000.000 USD**: classifier memprediksi
probabilitas transaksi "high" (AUC **0,9662**, akurasi **0,9551**), lalu dua
regressor terpisah memprediksi segmen low dan high. Prediksi akhir memakai
nilai harapan `p(high) * high + (1 - p) * low`, bukan label keras. Dibanding
baseline, MAE turun **8.235 USD (2,79%)** dan R² naik **0,055**.

### MAE dua tahap per borough (test)

| Borough | n | MAE (USD) | RMSE (USD) |
| --- | ---: | ---: | ---: |
| Staten Island | 683 | 128.676 | 205.148 |
| Bronx | 410 | 167.098 | 247.392 |
| Queens | 1.614 | 192.931 | 358.532 |
| Brooklyn | 1.120 | 427.790 | 851.053 |
| Manhattan | 46 | 3.533.278 | 6.898.867 |

MAE adalah ukuran galat tipikal yang dipakai sebagai acuan utama. RMSE dan R²
sangat dipengaruhi segelintir transaksi ekstrem (harga maksimum test 46 juta
USD), dan Manhattan hanya memiliki 46 baris test sehingga angkanya tidak stabil.

### Temuan eksperimen

| Eksperimen | Hasil | Kesimpulan |
| --- | --- | --- |
| Ablasi `zip_price_index_oof` | Test MAE 313.249 → 294.289; **+6,05%** | Fitur indeks harga ZIP membantu dan dipakai di model final |
| Model dua tahap | Test MAE 294.691 → 286.455; **+2,79%** | Dipakai sebagai model utama |
| Ukuran data 25% → 100% | MAE 311.759 → 296.450; tambahan 75%→100% hanya 0,4% | Manfaat mulai datar di sekitar 75% data |
| Fitur enrichment PLUTO | Terbaik +2,24% pada validation (satu holdout 15%) | Masih dalam noise; fitur snapshot 2026 tidak dipakai |

Laporan lengkap: `results/reports/` dan `results/bigdata/reports/`.

---

## 2. Dataset

| Sumber | Dataset | Peran |
| --- | --- | --- |
| NYC Open Data | [NYC Citywide Annualized Calendar Sales Update](https://data.cityofnewyork.us/d/w2pb-icbu) (`w2pb-icbu`), transaksi 2025 | Harga jual, tanggal, luas, tahun bangun, BBL, koordinat |
| NYC Department of City Planning | [Primary Land Use Tax Lot Output (PLUTO)](https://data.cityofnewyork.us/d/64uk-42ks) (`64uk-42ks`), snapshot **26v2** | Atribut bidang tanah dan bangunan, join lewat BBL |

Berkas mentah yang disertakan (tidak diubah):

| File | Baris | Kolom | Ukuran | SHA256 |
| --- | ---: | ---: | ---: | --- |
| `data/raw/property_sales_2025_raw.csv` | 84.693 | 29 | 20,7 MB | `6e7c1b73acc0cabe0aff48f98768e117e6dbb23048786b8c0a598aa0c2e79b70` |
| `data/raw/pluto_26v2_raw.csv` | 858.312 | 108 | 442,16 MiB | `4b31ee7acbe5e4bd3de089e95eb4d64388a82caaff184ed86c5a798f721a0654` |

PLUTO 26v2 adalah snapshot kondisi 2026, lebih baru daripada transaksi 2025.
Karena itu atribut penilaian pajak dan atribut pascatransaksi **tidak dipakai**
sebagai fitur; hanya atribut fisik dan lokasi yang lolos seleksi.

### Alur data

```text
data/raw/*.csv
   │  ingest (semua kolom string agar BBL 10 digit aman)
   ▼
HDFS /nyc-property/raw → /staging
   │  clean_sales + clean_pluto
   ▼
sales_clean (19.429 × 32)   pluto_clean (858.312 × 26)
   │  LEFT JOIN on BBL, match rate 99,75%, tanpa row explosion
   ▼
sales_pluto_merged (19.429 × 61)
   │  build_features: property_age, zip_price_index_oof (OOF 5-fold),
   │  jarak Haversine, data_split (GroupShuffleSplit per BBL)
   ▼
model_ready_candidate (19.429 × 11)
   │  validasi paritas terhadap ETL referensi
   ▼
data/input/nyc_housing_model_ready.csv  ← input resmi pemodelan
```

Dataset siap model berisi 11 kolom:
`gross_square_feet`, `numfloors`, `property_age`, `lotarea`,
`zip_price_index_oof`, `dist_midtown_km`, `dist_wall_street_km`,
`borough_name`, `family_type`, `sale_price`, `data_split`.
SHA256: `f50d7273408fe874011988c69b68251a872737ba2dfacd714ef63bca3c80b2cb`.

Rincian per subfolder, kamus kolom, dan aturan pembersihan ada di
[`data/README.md`](data/README.md).

> **Catatan:** `data/processed/model_ready_candidate/` adalah keluaran ETL,
> bukan input model. `zip_price_index_oof` di file kandidat berbeda dari
> dataset resmi pada 13.953 dari 19.429 baris, sehingga benchmark memakai
> `data/input/nyc_housing_model_ready.csv`.

---

## 3. Struktur repositori

```text
.
├── data/
│   ├── raw/            # CSV mentah resmi (tidak diubah)
│   ├── clean/          # ETL referensi untuk uji paritas
│   ├── input/          # nyc_housing_model_ready.csv (input resmi)
│   ├── interim/        # validated + prepared Parquet
│   ├── processed/      # keluaran ETL Spark
│   ├── output/         # metrik, prediksi, hasil eksperimen
│   └── README.md
├── models/             # artefak Spark ML (baseline, final, dua tahap, MLlib)
├── results/
│   ├── reports/        # laporan evaluasi, tuning, eksperimen
│   ├── bigdata/        # laporan & grafik ETL/EDA/MLlib
│   ├── figures/        # grafik evaluasi
│   └── logs/           # log eksekusi
├── scripts/            # entrypoint Docker, setup HDFS, validasi, EDA
├── src/
│   ├── core/           # config, SparkSession, preprocessing
│   ├── preparation/    # validasi input
│   ├── modeling/       # XGBoost baseline + dua tahap
│   ├── evaluation/     # evaluasi dan perbandingan model
│   ├── experiments/    # ablasi ZIP, ukuran data, enrichment
│   ├── diagnostics/    # smoke test, environment report
│   ├── bigdata/        # ETL HDFS + Spark + baseline MLlib
│   └── notebooks/      # viewer hasil
├── Dockerfile
├── compose.yaml
└── requirements.txt
```

Kode sumber didokumentasikan berlapis: [`src/README.md`](src/README.md)
berisi arsitektur dan urutan eksekusi, sedangkan setiap subfolder `src/`
memiliki `README.md` dengan format **Input / Proses / Output**.

Tiga CSV berukuran lebih dari 100 MB disimpan dengan **Git LFS**. Setelah
clone, jalankan `git lfs install` (sekali per mesin) lalu `git lfs pull` jika
file masih berupa pointer.

---

## 4. Prasyarat

- Docker Desktop dengan Docker Compose v2
- Minimal 4 CPU logical dan RAM 8 GB (container dibatasi 6 GB / 4 CPU)
- Ruang disk beberapa GB untuk image Hadoop + Python dan data
- Git dengan Git LFS
- Tidak perlu memasang Python, Java, atau Spark di host

Versi yang diuji ada di `requirements.txt` dan `Dockerfile`:
Ubuntu 24.04, OpenJDK 17, Hadoop 3.4.1, Spark 3.5.3, XGBoost 2.1.4,
Python 3.12.

---

## 5. Mulai cepat

```bash
git lfs install
git clone https://github.com/MCat-arch/bigdata_uas.git
cd bigdata_uas

# Build image + nyalakan HDFS dan Spark (build pertama beberapa menit)
docker compose up -d --build

# Tunggu healthcheck hijau
docker compose ps
```

Saat pertama kali dijalankan, entrypoint memformat NameNode, menyalakan
NameNode/DataNode/SecondaryNameNode, lalu menyalin kedua CSV mentah ke HDFS:

```bash
docker exec nyc-property-bigdata hdfs dfs -ls -h \
  /nyc-property/raw/property_sales /nyc-property/raw/pluto
```

Keluaran yang diharapkan: `sales_2025.csv` dan `pluto_26v2.csv`.

UI HDFS: <http://localhost:9870> (hanya bind ke `127.0.0.1`).

---

## 6. Coba hasil tanpa training ulang (± 3 menit)

Cara tercepat memahami hasil: muat model yang sudah disertakan, lalu evaluasi
ulang pada test set.

```bash
docker exec -it nyc-property-bigdata bash
cd /workspace

# 1. Evaluasi ulang model final pada test, tulis metrik + grafik
python src/evaluation/evaluate.py --mode reports

# 2. Pastikan artefak dua tahap bisa dimuat dan memprediksi
python src/modeling/two_stage.py --mode reload-check

# 3. Bandingkan baseline vs dua tahap
python src/evaluation/compare_models.py
```

Nilai yang diharapkan: MAE baseline ±294.691, MAE dua tahap ±286.455.
Perintah ini menulis ulang `data/output/metrics/*.json`,
`data/output/predictions/*`, dan `results/reports/*.md` dengan hasil evaluasi
baru; model tidak dilatih ulang.

Untuk pemeriksaan lingkungan dan integritas data:

```bash
python src/diagnostics/environment_report.py
python scripts/run_bigdata_validation.py   # paritas vs data/clean dan data/input
```

---

## 7. Reproduksi penuh dari data mentah

Semua perintah dijalankan **di dalam container** dari `/workspace`, kecuali
`docker compose`.

### 7.1 ETL Big Data (HDFS + Spark)

```bash
docker exec -it nyc-property-bigdata bash
cd /workspace/src
PYTHONPATH=/workspace/src python -m bigdata.run_pipeline
```

Waktu referensi: **± 27 menit** pada 4 vCPU / RAM 7,6 GB (join BBL mendominasi).
Tahap ini menulis Parquet ke `/nyc-property/processed/`, CSV inspeksi ke
`data/processed/`, serta `results/bigdata/logs/pipeline_run.json`.

Opsional, untuk memulai HDFS benar-benar kosong (menghapus volume HDFS, bukan
data lokal):

```bash
docker compose down -v
docker compose up -d
```

### 7.2 Validasi paritas dan EDA

```bash
cd /workspace
python scripts/run_bigdata_validation.py
python scripts/run_bigdata_eda.py
```

EDA menulis `results/bigdata/reports/eda_report.md` dan grafik di
`results/bigdata/figures/`.

### 7.3 Baseline Spark MLlib

```bash
cd /workspace/src
PYTHONPATH=/workspace/src python -m bigdata.train_mllib
```

Waktu referensi ± 3 menit. Output:
`data/output/metrics/mllib_baseline_test_metrics.json` dan
`results/figures/mllib_vs_xgboost.png`.

### 7.4 Pemodelan XGBoost

```bash
cd /workspace

# Validasi skema dan split → data/interim/validated/
python src/preparation/validate_input.py

# Preprocessing → data/interim/prepared/{train_core,validation,test}/
python src/core/preprocessing.py

# Tuning hanya pada train-core/validation
python src/modeling/train_xgboost.py --mode candidate-screening
python src/modeling/train_xgboost.py --mode tune

# Model final + evaluasi test sekali (training ± 27 detik)
python src/modeling/train_xgboost.py --mode final
python src/evaluation/evaluate.py --mode reports

# Model dua tahap
python src/modeling/two_stage.py --mode validation
python src/modeling/two_stage.py --mode final
python src/modeling/two_stage.py --mode reload-check
python src/evaluation/compare_models.py
```

### 7.5 Eksperimen

```bash
python src/experiments/run_zip_experiment.py
python src/experiments/run_size_experiment.py
python src/experiments/run_enrichment_experiment.py
python src/experiments/enrichment_deepdive.py
```

Ringkasan hasil ada di `results/reports/zip_index_experiment.md`,
`dataset_size_experiment.md`, dan `enrichment_experiment.md`.

---

## 8. Peta output

| Lokasi | Isi |
| --- | --- |
| `data/output/metrics/` | `final_test_metrics.json`, `two_stage_test_metrics.json`, `model_comparison.json`, `mllib_baseline_test_metrics.json`, `test_metrics_by_borough.csv` |
| `data/output/predictions/` | Prediksi test per model (Parquet) |
| `data/output/experiment_results/` | Trial tuning, ablasi ZIP, ukuran data, enrichment |
| `models/` | `final_xgboost_spark`, `final_preprocessing_pipeline`, `two_stage/`, `mllib_baseline/` |
| `results/reports/` | Laporan evaluasi, tuning, eksperimen |
| `results/bigdata/` | Profiling, EDA, laporan teknis, baseline MLlib, log pipeline |
| `results/figures/` | Grafik diagnostik dan perbandingan model |

---

## 9. Catatan reproducibility dan keterbatasan

- **Determinisme:** seed 42, split per BBL dengan `GroupShuffleSplit`, dan
  hyperparameter dibekukan sebelum test dievaluasi. Angka dapat berbeda tipis
  jika versi library berubah; gunakan `requirements.txt` yang disertakan.
- **Tanpa kebocoran grup:** tidak ada BBL yang muncul di train dan test
  (`group_overlap = 0`). Imputasi dan encoding hanya di-fit pada train-core.
- **Bukan cluster:** HDFS berjalan pseudo-distributed (`dfs.replication=1`) dan
  Spark `local[*]` pada 4 vCPU. Hasil runtime bukan bukti skalabilitas
  multi-node.
- **Snapshot PLUTO 2026:** atribut valuasi/pascatransaksi tidak dipakai karena
  waktunya setelah transaksi 2025.
- **Manhattan:** hanya 46 baris test, sehingga MAE borough ini tidak stabil.
- **Bukan penilaian resmi:** model adalah alat eksplorasi akademik, bukan
  appraisal properti.
- **Lisensi data:** ketentuan kedua portal belum dikonfirmasi tertulis di repo;
  periksa kembali sebelum penggunaan ulang.

---

## 10. Dokumentasi lanjutan

| Dokumen | Isi |
| --- | --- |
| [`data/README.md`](data/README.md) | Asal data, alur transformasi, peran tiap file, kamus kolom |
| [`src/README.md`](src/README.md) | Arsitektur kode, dependensi, urutan pipeline |
| `src/*/README.md` | Input, proses, dan output setiap modul |
| `results/reports/technical_report.md` | Ringkasan teknis evaluasi |
| `results/bigdata/reports/bigdata_technical_report.md` | Detail ETL, profiling, dan EDA |

## Sitasi data

- NYC Department of Finance. *NYC Citywide Annualized Calendar Sales Update*
  (`w2pb-icbu`). NYC Open Data.
- NYC Department of City Planning. *Primary Land Use Tax Lot Output (PLUTO)
  26v2* (`64uk-42ks`). NYC Open Data.
