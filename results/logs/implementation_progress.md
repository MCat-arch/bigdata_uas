# Implementation Progress Log

Proyek: NYC Property Valuation with Apache Spark & XGBoost
Acuan: `IMPLEMENTATION_PLAN.md` + master instruction + `data/reference/*.md`
Lingkungan eksperimen pemodelan awal: WSL2 Ubuntu 24.04, Python 3.12.3,
OpenJDK 17.0.21, PySpark 3.5.3, XGBoost 2.1.4, local[*] 4 vCPU, RAM 7,6 GB.
Lingkungan Big Data saat ini: Docker Compose, Ubuntu 24.04, Hadoop 3.4.1,
Spark 3.5.3, 4 CPU, batas memori container 6 GB; Docker Desktop di Windows
tetap memakai backend WSL2.

---

## Tahap 0 - Pemeriksaan dokumen, direktori, dan input

Status: **SELESAI**

- Dibaca: `IMPLEMENTATION_PLAN.md`, `data/reference/eda_report.md`,
  `data/reference/feature_dictionary.md`.
- Input dihitung ulang: 19.429 x 11, SHA256
  `F50D7273408FE874011988C69B68251A872737BA2DFACD714EF63BCA3C80B2CB`.
- Missing: gross_square_feet 110, numfloors 206, property_age 56, lotarea 76.
  Duplikat penuh 3 (semua di dalam split yang sama).
- Ketidaksesuaian tercatat: input CSV bukan Parquet; `data_dictionary.xlsx`
  tidak ada; `family_type` berupa string; environment Windows native padahal
  plan menyarankan Linux/WSL2.
- Keputusan pengguna: WSL2 Ubuntu, audit leakage berbasis dokumentasi+statistik,
  tuning 3 kandidat + 15 trial.

## Tahap 1 - Environment dan validasi data

Status: **SELESAI**

Perintah:
```
wsl --install -d Ubuntu-24.04 --no-launch
wsl -d Ubuntu-24.04 -u root -- bash scripts/setup_env.sh
python src/smoke_test.py
python src/environment_report.py
python src/validate_input.py
```

Hasil:
- Ubuntu 24.04.5, JDK 17.0.21, venv `/root/venv-nyc`,
  pyspark 3.5.3 / xgboost 2.1.4 / pandas 3.1.2 / numpy 2.5.5 /
  pyarrow 26.0.1 / scikit-learn 1.9.1 / matplotlib 3.11.2, `pip check` bersih.
- Smoke test: SparkSession OK, `SparkXGBRegressor` import OK, mini-fit 9,9 s,
  200 baris diprediksi.
- Validasi input: **PASS**, tanpa masalah yang menggagalkan; 2 peringatan
  (duplikat 3 baris; 75 baris `property_age` = 0 yang valid).

Error dan perbaikan:
- `ModuleNotFoundError: pandas` di Python worker Spark -> set
  `PYSPARK_PYTHON`/`spark.pyspark.python` ke interpreter venv.
- `Output column features already exists` waktu smoke test -> kolom `features`
  duplikat dihapus dari pembuatan DataFrame.

Output: `results/reports/environment_report.{txt,json}`,
`results/reports/input_validation.{json,md}`,
`data/interim/validated/nyc_housing_validated.parquet`, `requirements.txt`.

## Tahap 2 - Preprocessing

Status: **SELESAI**

Perintah: `python src/preprocessing.py`

Hasil:
- train-core 13.248 / validation 2.308 / test 3.873; tidak ada feature vector null.
- Pipeline final: Imputer(median) -> StringIndexer(keep) -> OneHotEncoder ->
  VectorAssembler; ukuran vector 14 (8 numerik + 6 bin borough termasuk bin
  "unknown" yang selalu nol).
- Median dari train-core: gross_square_feet 1800, numfloors 2, property_age 91,
  lotarea 2500, zip index 100, dist_midtown 16,30 km, dist_wall 15,25 km,
  family_type 1.
- Pipeline disimpan di `models/preprocessing_pipeline`.

Output: `data/interim/prepared/{train_core,validation,test}`,
`results/reports/preprocessing_report.{json,md}`.

## Tahap 3 - Kandidat dan tuning

Status: **SELESAI**

Perintah:
```
python src/train_xgboost.py --mode candidate-screening
python src/train_xgboost.py --mode tune
```

Hasil screening (validation MAE):
A 284.198 (19,1 s), B 284.109 (9,9 s), C 277.429 (29,9 s). C terbaik.

Random search 15 trial, seed 42: trial terbaik #13
`n_estimators=363, max_depth=9, lr=0.0151, min_child_weight=11, subsample=0.798,
colsample_bytree=0.532, gamma=0.191, alpha=2.988, lambda=2.881`
dengan validation MAE 271.324. Rentang 15 trial: 271.324-298.579.

Error dan perbaikan:
- `RegressionEvaluator ... metricName mape` tidak didukung Spark 3.5.3 ->
  MAE/RMSE/R2 lewat evaluator, MAPE dihitung manual dengan agregasi.

Output: `data/output/experiment_results/candidate_screening.csv`,
`random_search_trials.csv`, `results/reports/candidate_screening.json`,
`tuning_trials.json`.

## Tahap 4 - Final training dan evaluasi

Status: **SELESAI**

Perintah:
```
python src/train_xgboost.py --mode final
python src/evaluate.py --mode reports
```

Hasil (test, sekali):
MAE 294.690,60 | RMSE 984.221,42 | R2 0,5774 | MAPE 0,3778.
Train: MAE 236.272,17 | R2 0,8184. Preprocessing 9,9 s; training 27,4 s.

Metrik per borough: Manhattan MAE 3.780.009 (n=46), Brooklyn 432.200,
Queens 200.254, Bronx 170.040, Staten Island 132.453.

Model + pipeline dimuat ulang dari disk dan memprediksi 5 baris test
(`reload_check` di `final_test_metrics.json`), jadi artefak tersimpan valid.

Error dan perbaikan:
- Reload check gagal karena parquet prepared hanya menyimpan sebagian kolom ->
  membaca `data/interim/validated/nyc_housing_validated.parquet` untuk baris uji.

Output: `models/final_xgboost_spark`, `models/final_preprocessing_pipeline`,
`data/output/predictions/test_predictions.parquet`,
`data/output/metrics/final_test_metrics.json`,
`results/reports/final_params.json`, `results/reports/final_evaluation.md`.

## Tahap 5 - Dua eksperimen

Status: **SELESAI**

### 5a. ZIP index (`python src/run_zip_experiment.py`)

| model | fitur | val MAE | test MAE |
| --- | --- | --- | --- |
| A tanpa ZIP | 8 | 248.388 | 313.249 |
| B dengan ZIP | 9 | 230.140 | 294.289 |

Delta MAE (A-B) = 18.248 USD (+7,35%) pada validation, 18.960 USD (+6,05%)
pada test. Audit leakage berbasis dokumentasi + statistik: distribusi index
train/test hampir sama (median 100,0; Spearman vs harga 0,484 vs 0,500),
korelasi dengan jarak -0,303, 499 nilai unik. SKema OOF tidak dapat
direkonstruksi karena CSV tidak memuat ZIP/tanggal.

Error dan perbaikan: `DataFrame.corr` tidak mendukung Spearman ->
dihitung dengan pandas dari hasil `toPandas()`.

### 5b. Ukuran data dan runtime (`python src/run_size_experiment.py`)

| fraction | baris | preprocessing (s) | training (s) | test MAE | test R2 |
| --- | --- | --- | --- | --- | --- |
| 25% | 3.890 | 4,80 +/- 3,19 | 17,03 +/- 5,09 | 311.759 | 0,5075 |
| 50% | 7.779 | 2,55 +/- 0,39 | 14,74 +/- 0,18 | 302.066 | 0,5514 |
| 75% | 11.666 | 1,92 +/- 0,11 | 15,11 +/- 0,71 | 297.751 | 0,5652 |
| 100% | 15.556 | 1,63 +/- 0,37 | 15,52 +/- 0,34 | 296.450 | 0,5665 |

Keputusan metodologis yang dicatat: evaluasi memakai test set tetap karena
subset 100% sama dengan seluruh train sehingga validation akan in-sample.
Parameter sudah dibekukan sebelum eksperimen dan hasil ini tidak dipakai
memilih model. Ini sesuai opsi yang diberikan plan bagian 7.2.

Error dan perbaikan:
- `KeyError: features` saat transform validation -> validation harus
  ditransform pipeline subset lebih dulu.
- Run pertama memakai validation dan menghasilkan 100% in-sample -> diulang
  dengan test (angka di atas berasal dari run kedua).

Output: `data/output/experiment_results/zip_index_comparison.csv`,
`zip_index_audit.json`, `dataset_size_runtime.csv`,
`dataset_size_runtime_summary.csv`, `dataset_size_environment.json`,
`results/figures/zip_index_metrics.png`, `dataset_size_runtime.png`,
`dataset_size_metrics.png`, laporan MD di `results/reports/`.

## Tahap 6 - Dokumentasi, README, screenshot

Status: **SELESAI**

- `README.md`, `docs/data_contract.md`, `docs/literature_review.md`,
  `docs/experiment_protocol.md`, `docs/screenshot_index.md`,
  `results/reports/technical_report.md`.
- Notebook viewer: `notebooks/01..06_*.ipynb` (dibangun oleh
  `scripts/make_notebooks.py`, seluruh code cell sudah diuji eksekusi).
- Screenshot S01-S15 diambil dari jendela terminal aktual memakai
  `scripts/capture_window.ps1` + `scripts/shots/Sxx.sh`.
- Grafik: actual_vs_predicted, residual_distribution, error_by_borough,
  zip_index_metrics, dataset_size_runtime, dataset_size_metrics.

Catatan kecil:
- `models/experiment_models/` dibiarkan kosong; model eksperimen A/B hanya
  dievaluasi dan tidak dipersist karena tidak dibutuhkan deliverable, sementara
  model final dan pipeline final tersimpan dan diuji reload.
- Venv Windows `.venv` yang sempat dibuat pada sesi awal dihapus karena
  environment dipindah ke WSL2.

## Tahap 7 - Model dua tahap dan pembaruan bukti

Status: **SELESAI**

Perintah:
```
python src/two_stage.py --mode validation
python src/two_stage.py --mode final
python src/two_stage.py --mode reload-check
python src/compare_models.py
```

Hasil validation (2.308 baris): baseline MAE 271.324 -> dua tahap 268.443
(-2.881, -1,06%); median AE 136.986 -> 133.557. AUC classifier 0,9748;
akurasi 0,9649. MAE naik hanya di segmen >= 5 juta (2,33 -> 2,51 juta).

Hasil test (3.873 baris, sekali): MAE 294.691 -> 286.455 (-8.235, -2,79%),
RMSE 984.221 -> 917.717, R2 0,5774 -> 0,6326, MAPE 37,78% -> 37,16%,
median AE 133.237 -> 130.801. AUC classifier 0,9662; akurasi 0,9551.

Error dan perbaikan:
- `SparkXGBClassifier` menolak parameter `objective` kustom -> dihapus,
  objective biner dipilih otomatis oleh estimator.
- Kolom label `is_high` hilang saat prediksi karena hanya dibuat di fit ->
  `predict()` sekarang menambahkan label lebih dulu.
- `price_band` belum ada saat menyimpan prediksi -> band ditambahkan sebelum
  select; `vector_to_array` tidak bisa dipakai pada nilai DenseVector hasil
  collect -> akses indeks langsung.

Output: `models/two_stage/` (preprocessor, classifier, regressor_low,
regressor_high), `data/output/predictions/two_stage_test_predictions.parquet`,
`data/output/metrics/two_stage_test_metrics.json`,
`data/output/metrics/model_comparison.json`,
`results/reports/two_stage_validation.{json,md}`,
`two_stage_evaluation.md`, `model_comparison.md`,
figures `two_stage_actual_vs_predicted.png`, `two_stage_error_by_band.png`,
`two_stage_residual_distribution.png`, `two_stage_vs_baseline.png`.
Screenshot baru S16-S18; S15 diambil ulang.

## Tahap 8 - Uji fitur enrichment dari data mentah

Status: **SELESAI**

Perintah:
```
python src/run_enrichment_experiment.py --mode holdout
python src/enrichment_deepdive.py
```

Data mentah `sales_pluto_merged.csv` (19.429 x 61) dicocokkan per posisi dengan
dataset model-ready; split BBL direproduksi persis (0 baris meleset). Train
dipecah 13.222 train-core / 2.334 validation.

Hasil holdout (baseline MAE 290.544):
- `building_class_at_time_of` + `zonedist1` + `nta`: 284.049 (+2,24%);
  bootstrap CI [+245; +12.978], P=0,980.
- `location_all` (nta + community_board + council_district): 285.812 (+1,63%).
- `building_class_at_time_of` saja: +0,51%; `zonedist1` saja: +0,24%.
- `physical_pluto` (bldgfront/depth, lotfront/depth, numbldgs): -0,27% (ditolak).
- `residential_units`/`total_units` (snapshot 2026): +1,53%, hanya diagnostik.

5-fold CV: base 283.169; bldg+zoning 279.084; community_board 278.864;
location_all 277.232; bldg+zoning+nta 277.467; units 277.150. Arah sama,
tetapi besarnya hanya ~2%.

Kesimpulan: enrichment yang sah ada, tetapi dampaknya kecil dan tidak
menyembuhkan bias rumah murah. `assesstot`/`assessland`/units tetap ditolak
karena leakage waktu.

Output: `results/reports/enrichment_review.md`,
`enrichment_experiment.{json,md}`, `enrichment_deepdive.{json,md}`,
`data/output/experiment_results/enrichment_holdout.csv`,
`results/figures/enrichment_delta.png`, `enrichment_bootstrap.png`.

## Ringkasan Definition of Done

- [x] Environment dan versi tercatat
- [x] SparkSession berhasil
- [x] SparkXGBRegressor import dan mini-fit berhasil
- [x] Dataset lolos validasi
- [x] Data contract dan family_type terkonfirmasi (ordinal 1/2/3)
- [x] Preprocessing hanya fit pada training
- [x] Tiga kandidat hyperparameter diuji pada validation
- [x] Hyperparameter final dipilih dengan alasan tercatat
- [x] Model final dilatih pada seluruh training split
- [x] Test MAE, RMSE, R2 tersedia
- [x] Model dan preprocessing dapat di-load ulang
- [x] Eksperimen ZIP index selesai
- [x] Eksperimen ukuran data/runtime selesai
- [x] Grafik dan laporan tersedia
- [x] Model dua tahap dilatih, dievaluasi, dan dimuat ulang
- [x] Screenshot S01-S18 tersedia
- [x] README dan dokumentasi lengkap
- [x] Tidak ada klaim tanpa output aktual

## Kendala dan keterbatasan yang perlu diketahui

1. Skema OOF `zip_price_index_oof` tidak dapat diverifikasi numerik; audit
   hanya dokumentasi + statistik (disetujui pengguna).
2. Manhattan sangat sedikit (237 baris) sehingga MAE borough ini ekstrem.
3. RMSE/R2 test didominasi transaksi 46 juta USD.
4. Local mode 4 core; bukan bukti skalabilitas cluster.
5. Local mode + 363 tree membuat runtime training hampir datar terhadap
   ukuran data 3.890-15.556 baris.

## Pipeline Big Data (HDFS + Spark) â€” selesai

- [x] HDFS pseudo-distributed (Hadoop 3.4.1) + Spark 3.5.3
- [x] ETL tahap 0-4: ingest, clean sales/PLUTO, join BBL, fitur
- [x] Validasi: sales_clean, pluto_clean, merged IDENTIK dengan data/clean
- [x] model_ready: 10/11 kolom + data_split identik; OOF beda (referensi tidak konsisten)
- [x] EDA + 6 grafik
- [x] Laporan: comparison_analysis.md, bigdata_technical_report.md
- [x] Model XGBoost lama tidak diubah; dataset baru masih kandidat

## Baseline Spark MLlib (HDFS) - selesai

- [x] Input tervalidasi XGBoost disalin ke HDFS `/processed/xgboost_model_input`; verifikasi dua arah: 0 baris beda
- [x] src/bigdata/train_mllib.py: LinearRegression + GBTRegressor membaca salinan HDFS yang identik
- [x] Fitur/nilai fitur/target/split identik XGBoost (14 elemen; 15.556/3.873); raw `model_ready_candidate` dikecualikan karena OOF berbeda
- [x] MAE Linear 366.537; GBT 320.436 (XGB 294.691; dua tahap 286.455)
- [x] Prediksi + metrik ditulis ke HDFS analytics/ dan lokal
- [x] Screenshot S19-S23 diperbarui untuk menunjukkan input HDFS yang tepat + indeks
- [x] Artikel: abstrak, 2.6, 3.6, kesimpulan, koreksi 2.2, lisensi
- [x] Audit panduan diperbarui: docs/bigdata/panduan_compliance_audit.md

## Tahap 9 - Migrasi dan verifikasi Docker

Status: **SELESAI**

- Docker Engine 29.7.2, Compose 5.5.1; service HDFS/Spark sehat dengan batas
  4 CPU / 6 GB. Hadoop 3.4.1, Spark 3.5.3, Python 3.12.3, Java 17.0.21.1,
  dan XGBoost 2.1.4 diverifikasi di container.
- ETL penuh selesai dalam 1.596,22 detik; penggunaan puncak tercatat sekitar
  4,4 GB. `sales_clean`, `pluto_clean`, dan `merged` identik dengan referensi;
  selisih `zip_price_index_oof` tetap merupakan isu referensi yang diketahui.
- EDA dijalankan dan MLlib dilatih di Docker. Input MLlib diverifikasi identik
  dua arah setelah staging ke HDFS. HDFS aman dan data bertahan setelah
  container dibuat ulang.
- Model XGBoost baseline dan dua tahap berhasil dimuat ulang di Docker.
  Baseline menghasilkan MAE test 294.690,60 pada 3.873 baris. Model XGBoost
  resmi tidak dilatih ulang di Docker; hasil lama tidak diklaim sebagai
  pelatihan Docker.
- Perbaikan `local_uri()` di `src/config.py` memaksa pembacaan/penulisan Spark
  lokal memakai `file://`, tanpa mengubah URI HDFS. Evaluasi model, reload
  check dua tahap, preprocessing, dan kompilasi modul berhasil.
- Trade-off: container mengemas dependensi dan persistensi HDFS dalam named
  volume, tetapi memakai CPU/RAM dan ruang disk image/volume; Docker Desktop
  di Windows tetap berbasis WSL2. Tidak ada benchmark A/B terkontrol versus
  WSL.
- Dokumentasi disinkronkan pada README, runbook HDFS, panduan setup, dan
  artikel Markdown/TeX/DOCX.

## Tahap 10 - Presentasi Canva

Status: **MENUNGGU LOGIN CANVA**

- Deck 10 slide berbahasa Indonesia sudah dibuat dengan palet hijau/beige
  sesuai template dan isi jurnal; file `results/presentations/nyc_property_valuation_docker.pptx`.
- Link template Canva berhasil dibuka, tetapi belum ada login Canva di Vault.
  Permintaan aman untuk menyimpan login ke Vault sudah dikirim; desain Canva
  belum disimpan atau diubah agar template sumber tidak tertimpa.

