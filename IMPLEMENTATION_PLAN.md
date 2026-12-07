# Implementation Plan --- NYC Property Valuation with Apache Spark & XGBoost

**Versi:** 1.0\
**Tanggal:** 7 Desember 2026\
**Tujuan:** Panduan eksekusi agent lokal untuk Fase 4--6: setup,
validasi input, preprocessing Spark, tuning XGBoost, dua eksperimen,
output, screenshot, dan constraints.

## 0. Instruksi utama untuk agent

Anda adalah implementation agent Fase 4--6. Kerjakan berurutan, jangan
mengarang hasil, jangan mengubah input tanpa jejak, dan jangan
menggunakan test set untuk tuning.

**Tujuan:** estimasi `sale_price` (USD) menggunakan
`xgboost.spark.SparkXGBRegressor` pada Spark DataFrame.

Fase 1--3 dikerjakan device lain: collection/integration → HDFS → Spark
processing/analytics. Device ini menerima processed dataset hasil Fase
3. Jika HDFS tidak dapat diakses lintas-device, gunakan ekspor
Parquet/CSV dari HDFS dan dokumentasikan mekanisme handoff tersebut.

**Deliverables:** environment report, input validation report, Spark
preprocessing, model XGBoost tersimpan, test predictions, MAE/RMSE/R²,
tuning log, eksperimen ZIP index, eksperimen ukuran data/runtime,
grafik, README, laporan teknis, screenshot terminal aktual.

### Aturan umum

-   Jangan mengubah target, fitur, atau split tanpa persetujuan.
-   Jangan gunakan test set untuk tuning, preprocessing fit, atau
    pemilihan model.
-   Nilai parameter jurnal adalah referensi kandidat, bukan optimal
    otomatis.
-   Jangan membuat screenshot palsu; ambil dari terminal aktual.
-   Catat versi software, seed, Spark config, parameter, runtime, dan
    path output.

## 1. Environment dan struktur proyek

### 1.1 Environment rekomendasi

Gunakan Ubuntu Linux/WSL2 (atau Linux native), Python 3.12, JDK 17,
PySpark, dan XGBoost yang menyediakan `xgboost.spark.SparkXGBRegressor`.
Gunakan Spark local mode `local[*]` pada satu device. Ini bukan bukti
cluster multi-node.

XGBoost PySpark estimator didokumentasikan untuk Linux; verifikasi
kompatibilitas versi sebelum instalasi. Jangan mengasumsikan versi
terbaru semua library pasti kompatibel.

Dokumentasi: -
https://spark.apache.org/docs/latest/api/python/getting_started/install.html -
https://xgboost.readthedocs.io/en/stable/tutorials/spark_estimator.html -
https://xgboost.readthedocs.io/en/stable/python/python_api.html

Sebelum mengunci versi: 1. Periksa dokumentasi PySpark/XGBoost. 2.
Install versi kompatibel. 3. Jalankan
`from xgboost.spark import SparkXGBRegressor`. 4. Jalankan mini-fit pada
Spark DataFrame sintetis. 5. Setelah sukses, simpan versi aktual di
`requirements.txt` dan `environment_report.txt`.

### 1.2 Struktur folder

``` text
nyc-property-xgboost/
├── data/
│   ├── input/nyc_housing_model_ready.parquet
│   ├── reference/data_dictionary.xlsx
│   ├── interim/validated/
│   ├── interim/prepared/
│   └── output/
│       ├── predictions/
│       ├── metrics/
│       └── experiment_results/
├── models/
│   ├── final_xgboost_spark/
│   └── experiment_models/
├── notebooks/
│   ├── 01_environment_and_data_validation.ipynb
│   ├── 02_preprocessing_and_split.ipynb
│   ├── 03_hyperparameter_candidates.ipynb
│   ├── 04_final_training_and_test_evaluation.ipynb
│   ├── 05_experiment_zip_index.ipynb
│   └── 06_experiment_dataset_size.ipynb
├── src/
│   ├── config.py
│   ├── spark_session.py
│   ├── validate_input.py
│   ├── preprocessing.py
│   ├── train_xgboost.py
│   ├── evaluate.py
│   ├── run_zip_experiment.py
│   └── run_size_experiment.py
├── results/{figures,logs,reports}/
├── docs/{data_contract,literature_review,experiment_protocol}.md
├── screenshots/
│   ├── 01_environment/
│   ├── 02_input_validation/
│   ├── 03_spark/
│   ├── 04_training/
│   ├── 05_evaluation/
│   └── 06_experiments/
├── requirements.txt
├── README.md
└── .gitignore
```

Jangan commit dataset besar/rahasia ke Git. Bila data tidak disertakan,
dokumentasikan path dan checksum.

## 2. Input dan data contract

### 2.1 Input

Utamakan `nyc_housing_model_ready.parquet`; CSV boleh digunakan bila
Parquet tidak tersedia. Dataset yang sebelumnya diperiksa berisi 19.429
baris × 11 kolom, tetapi agent wajib menghitung ulang karena file aktual
mungkin berbeda versi.

### 2.2 Kolom yang diharapkan

  Kolom                   Peran             Perlakuan
  ----------------------- ----------------- -------------------------------
  `gross_square_feet`     Fitur numerik     Pertahankan
  `numfloors`             Fitur numerik     Pertahankan
  `property_age`          Fitur numerik     Pertahankan
  `lotarea`               Fitur numerik     Pertahankan
  `zip_price_index_oof`   Fitur numerik     Pertahankan; audit leakage
  `dist_midtown_km`       Fitur numerik     Pertahankan
  `dist_wall_street_km`   Fitur numerik     Pertahankan
  `borough_name`          Kategorikal       StringIndexer + OneHotEncoder
  `family_type`           Numerik diskrit   Integer 1, 2, 3
  `sale_price`            Target            USD
  `data_split`            Metadata split    Bukan fitur

### 2.3 Aturan `family_type`

Asumsi yang wajib dikonfirmasi dengan data dictionary: - 1 = satu
keluarga; - 2 = dua keluarga; - 3 = tiga keluarga.

Jika benar, perlakukan sebagai jumlah keluarga (discrete numeric/count),
pertahankan integer 1/2/3, jangan one-hot encode. Jangan memaksakan
monotonic constraint; hubungan positif adalah hipotesis yang perlu
dipelajari dari data, bukan aturan universal. Jika definisi sumber
berbeda/tidak jelas, hentikan dan minta klarifikasi.

### 2.4 Validasi input

Buat `src/validate_input.py` dan notebook validasi untuk memeriksa: 1.
File ada dan terbaca. 2. Kolom wajib tersedia. 3. Row/column count. 4.
Schema dan tipe aktual. 5. Missing value per kolom. 6. Duplikasi baris
penuh. 7. Distribusi `data_split`. 8. Nilai unik `family_type`. 9.
`sale_price` numerik dan positif. 10. Statistik deskriptif fitur. 11.
Kategori `borough_name`. 12. Nilai ekstrem/invalid untuk review. 13.
Ketersediaan kolom ZIP/BBL/identifier pada file pendukung.

Output: `results/reports/input_validation.json`, `.md`, screenshot.
**Stop** jika target/split/kolom wajib tidak valid atau arti
`family_type` belum jelas.

### 2.5 Split dan leakage

-   Gunakan `data_split` dari Fase 3 jika tervalidasi.
-   `train` untuk training; `test` dikunci untuk evaluasi final.
-   Jangan gunakan `data_split` sebagai predictor.
-   Validation/tuning hanya berasal dari train (misalnya split train
    85:15 dengan seed tetap atau CV).
-   Fit imputasi/encoding hanya pada train/fold, lalu transform
    validation/test.
-   Audit cara membentuk `zip_price_index_oof`. Test index harus berasal
    dari referensi training, bukan harga transaksi test. Pada CV, hitung
    index tanpa target fold validasi. Jika proses OOF tidak dapat
    diverifikasi, catat risiko leakage dan jangan klaim hasil bebas
    leakage.

## 3. Setup environment

### 3.1 Pemeriksaan terminal

``` bash
uname -a
lsb_release -a
python3 --version
java -version
free -h
nproc
df -h
```

Screenshot OS, Python, Java, RAM, CPU, disk.

### 3.2 Java 17 (Ubuntu)

``` bash
sudo apt update
sudo apt install -y openjdk-17-jdk
java -version
javac -version
readlink -f "$(which java)"
```

Atur `JAVA_HOME` berdasarkan path aktual, bukan menyalin contoh path
tanpa verifikasi. Reload shell dan tampilkan `echo "$JAVA_HOME"`.

### 3.3 Python virtual environment

``` bash
mkdir -p ~/projects/nyc-property-xgboost
cd ~/projects/nyc-property-xgboost
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip setuptools wheel
```

Paket minimum: `pyspark`, `xgboost`, `pandas`, `numpy`, `pyarrow`,
`scikit-learn` (bila dibutuhkan), `matplotlib`, `jupyter`, `psutil`;
`optuna` opsional.

Setelah versi kompatibel dipilih:

``` bash
python -m pip freeze > requirements.txt
python -m pip check
```

Screenshot aktivasi venv, instalasi, `pip check`, versi library.

### 3.4 Smoke test

Buat `src/smoke_test.py` yang: - membuat SparkSession `local[*]`; -
menampilkan Spark/Python version; - membuat Spark DataFrame sintetis; -
membuat `features` Vector; - import `SparkXGBRegressor`; - fit model
mini dengan sedikit tree; - melakukan transform/prediction; - stop
Spark.

Import wajib:

``` python
from pyspark.sql import SparkSession
from xgboost.spark import SparkXGBRegressor
```

Jalankan `python src/smoke_test.py`. Jangan beralih diam-diam ke
scikit-learn `XGBRegressor` jika gagal. Simpan traceback dan perbaiki
kompatibilitas terlebih dahulu.

## 4. Spark session dan preprocessing

### 4.1 Pembacaan data

Parquet:

``` python
df = spark.read.parquet(input_path)
```

CSV:

``` python
df = (spark.read.option("header", True)
      .option("inferSchema", True).csv(input_path))
```

Setelah schema dikonfirmasi, tetapkan schema eksplisit. Jangan menimpa
input. Simpan salinan tervalidasi ke `data/interim/validated/`.

SparkSession: - `master("local[*]")` - app name `NYCPropertyXGBoost` -
atur `spark.sql.shuffle.partitions` berdasarkan resource lokal (misalnya
8/16 sebagai titik awal, bukan angka universal). - catat config aktual.

### 4.2 Feature set

``` python
NUMERIC_FEATURES = [
    "gross_square_feet", "numfloors", "property_age", "lotarea",
    "zip_price_index_oof", "dist_midtown_km", "dist_wall_street_km",
    "family_type"
]
CATEGORICAL_FEATURES = ["borough_name"]
TARGET = "sale_price"
```

### 4.3 Missing values dan encoding

-   Numerik: imputasi median yang dipelajari dari training saja.
-   `borough_name`: jika missing, gunakan kategori missing eksplisit
    yang didokumentasikan.
-   Jangan imputasi target; keluarkan baris target null dan catat
    jumlahnya.
-   `StringIndexer(handleInvalid="keep")` untuk borough.
-   `OneHotEncoder` untuk borough.
-   `VectorAssembler` untuk menggabungkan fitur.
-   `family_type` tetap integer numerik.
-   Gunakan Spark ML Pipeline atau objek transformasi yang di-fit hanya
    pada training dan disimpan untuk reuse.

Output preprocessing report, schema prepared data, feature order, serta
Parquet interim.

## 5. Tinjauan literatur dan hyperparameter

### 5.1 Prinsip

Literatur menjadi dasar ruang pencarian, bukan bukti parameter tersebut
pasti optimal untuk NYC. Dataset, target, skala, jumlah observasi, dan
validasi berbeda. Parameter terbaik harus dipilih dari validation data
proyek.

### 5.2 Penelitian relevan

**Studi 1 --- Sharma, Harsora, & Ogunleye (2024).**\
"An Optimal House Price Prediction Algorithm: XGBoost." *Analytics*,
3(1), 30--45. DOI: https://doi.org/10.3390/analytics3010003\
Dataset Ames, Iowa; membandingkan beberapa algoritma dan menggunakan
GridSearchCV. Tabel tuning melaporkan `objective=reg:squarederror`,
`gamma=0.001`, `max_depth=10`, `min_child_weight=50`, `subsample=1`.
Tabel tidak menyajikan seluruh parameter dalam satu konfigurasi lengkap,
jadi jangan mengklaimnya sebagai konfigurasi lengkap.
`min_child_weight=50` perlu diuji, bukan diasumsikan cocok.\
URL: https://www.mdpi.com/2813-2203/3/1/3

**Studi 2 --- Kmen, Navratil, & Giannopoulos (2024).**\
"Location, Location, Location: The Power of Neighborhoods for Apartment
Price Predictions Based on Transaction Data." *ISPRS International
Journal of Geo-Information*, 13(12), 425. DOI:
https://doi.org/10.3390/ijgi13120425\
83.527 transaksi apartemen Vienna; randomized search 50 iterasi dan
5-fold validation. Search space: `n_estimators` 200--2000; `max_depth`
9--16; `learning_rate` 0.001--0.075; `min_child_weight` 4--9; `gamma`
0.1--0.4; `subsample` 0.5--0.9; `colsample_bytree` 0.6--1.0. Kedalaman
tinggi pada studi tersebut tidak otomatis cocok untuk dataset kita yang
lebih kecil dan fitur terbatas.\
URL: https://www.mdpi.com/2220-9964/13/12/425

**Studi 3 --- Neves, Aparicio, & de Castro Neto (2024).**\
"The Impacts of Open Data and eXplainable AI on Real Estate Price
Predictions in Smart Cities." *Applied Sciences*, 14(5), 2209. DOI:
https://doi.org/10.3390/app14052209\
Prediksi properti Lisbon dengan XGBoost dan Optuna. Menggunakan 80:20
split, 10-fold CV pada training, 100 trial, MAE sebagai objective, dan
early stopping. Baseline optimum: `n_estimators=1961`, `max_depth=8`,
`learning_rate=0.007`, `subsample=0.74`, `colsample_bytree=0.57`,
`gamma=0.27`, `reg_lambda=1.84`, `reg_alpha=2.23`, `min_child_weight=3`.
Open-data model: `2031`, `11`, `0.013`, `0.72`, `0.60`, `0.10`, `1.95`,
`2.10`, `11` untuk parameter yang sama urutannya. Jumlah tree tinggi dan
learning rate rendah dapat meningkatkan runtime; gunakan sebagai
rujukan, bukan nilai final.\
URL: https://www.mdpi.com/2076-3417/14/5/2209

**Studi 4 --- SHAP-Based XGBoost Approach for Determining the Drivers of
Housing Price Variation: Evidence from Wuxi, China.**\
*Journal of Urban Planning and Development* (ASCE). DOI:
https://doi.org/10.1061/JUPDDM.UPENG-6956\
Informasi tabel yang terindeks melaporkan konfigurasi grid-search:
`n_estimators=200`, `max_depth=6`, `learning_rate=0.1`, `subsample=0.8`,
`colsample_bytree=0.8`. Halaman penerbit tidak dapat dibuka penuh saat
penelusuran; verifikasi artikel lengkap sebelum mengutip rincian lain.\
URL: https://ascelibrary.org/doi/full/10.1061/JUPDDM.UPENG-6956

### 5.3 Sintesis parameter

Parameter yang layak dituning: - `n_estimators` - `max_depth` -
`learning_rate` - `min_child_weight` - `subsample` -
`colsample_bytree` - `gamma` - `reg_alpha` - `reg_lambda`

Tidak ada nilai universal. Depth mengontrol kompleksitas pohon; learning
rate dan jumlah tree saling terkait; sampling dan regularisasi membantu
mengendalikan overfitting.

### 5.4 Tiga kandidat awal

Gunakan tiga kandidat berikut untuk screening. Angka yang tidak
dilaporkan langsung oleh paper merupakan penyesuaian rancangan
eksperimen dan harus disebut demikian.

  -----------------------------------------------------------------------------------
  Parameter                A: Wuxi-inspired          B: Moderate   C: Lisbon-inspired
  -------------------- -------------------- -------------------- --------------------
  `n_estimators`                        200                  500                 1000

  `max_depth`                             6                    4                    8

  `learning_rate`                      0.10                 0.05                 0.02

  `min_child_weight`                      4                    5                    8

  `subsample`                          0.80                 0.80                 0.72

  `colsample_bytree`                   0.80                 0.80                 0.60

  `gamma`                              0.10                 0.10                 0.20

  `reg_alpha`                           0.0                  0.0                  1.0

  `reg_lambda`                          1.0                  1.5                  2.0

  `objective`            `reg:squarederror`   `reg:squarederror`   `reg:squarederror`
  -----------------------------------------------------------------------------------

A mendekati konfigurasi Wuxi. B menjadi pembanding sederhana dan lebih
konservatif. C mengadaptasi pola Lisbon dengan jumlah tree lebih rendah
agar screening lokal lebih realistis.

### 5.5 Tuning lanjutan

Setelah screening tiga kandidat, lakukan Random Search atau Optuna TPE
sebanyak 20--30 trial jika resource memungkinkan.

Ruang pencarian awal: - `n_estimators`: 200--1200 - `max_depth`: 3--9 -
`learning_rate`: 0.01--0.15 (log scale) - `min_child_weight`: 1--12 -
`subsample`: 0.65--1.0 - `colsample_bytree`: 0.5--1.0 - `gamma`:
0--0.5 - `reg_alpha`: 0--3 - `reg_lambda`: 0.5--5

Objective utama: validation MAE (USD); RMSE dan R² pendamping. Tuning
hanya di training data. Jangan paralelkan terlalu banyak trial pada
laptop. Bila early stopping digunakan, validation indicator harus benar
dan test set tidak boleh menjadi validation.

### 5.6 Prosedur pemilihan final

1.  Pisahkan train/test berdasarkan `data_split`.
2.  Bagi train menjadi train-core/validation (misalnya 85:15 dengan seed
    tetap) atau CV di dalam train.
3.  Jalankan Kandidat A, B, C.
4.  Bandingkan validation MAE/RMSE/R² dan train-validation gap.
5.  Pilih kandidat dengan validation MAE terbaik; lakukan tuning
    terbatas bila layak.
6.  Bekukan parameter.
7.  Refit pada seluruh training split.
8.  Evaluasi sekali pada test.
9.  Simpan seluruh trial log dan konfigurasi.

Gunakan istilah "hyperparameter terbaik pada validation protocol dataset
ini", bukan "optimal universal".

## 6. Fase 4 --- Final training

Gunakan `xgboost.spark.SparkXGBRegressor`, bukan scikit-learn
XGBRegressor.

Parameter inti: - `features_col="features"` - `label_col="sale_price"`
(atau alias yang konsisten) - `prediction_col="prediction"` -
`num_workers` disesuaikan resource - `objective="reg:squarederror"` -
parameter lain berasal dari hasil tuning.

Periksa dukungan/nama parameter pada API versi yang terpasang.

### Evaluasi

Hitung: \[ MAE =
`\frac{1}{n}`{=tex}`\sum`{=tex}\_{i=1}\^{n}\|y_i-`\hat `{=tex}y_i\| \]
\[ RMSE = `\sqrt{\frac{1}{n}\sum_{i=1}^{n}(y_i-\hat y_i)^2}`{=tex} \] \[
R\^2 =
1-`\frac{\sum_{i=1}^{n}(y_i-\hat y_i)^2}{\sum_{i=1}^{n}(y_i-\bar y)^2}`{=tex}
\]

Simpan actual, prediction, residual (`actual - prediction`), absolute
error, dan APE bila target bukan nol. Buat grafik actual-vs-predicted,
residual distribution, dan error per borough. Jangan menghapus outlier
hanya karena error besar.

Simpan: - model SparkXGB; - preprocessing model/pipeline; - parameter
final JSON; - feature list/schema; - versi environment; - predictions
Parquet; - metrics JSON.

Uji reload model dan prediksi beberapa baris sebelum menyatakan model
tersimpan dengan benar.

## 7. Fase 5 --- Dua eksperimen

### 7.1 Eksperimen ZIP Price Index

Pertanyaan: apakah `zip_price_index_oof` meningkatkan prediksi?

-   Model A: 8 fitur, tanpa ZIP index.
-   Model B: 9 fitur, dengan ZIP index.
-   Algoritma, hyperparameter final, split, seed, dan preprocessing lain
    sama.
-   Perbedaan hanya satu fitur.

\[ `\Delta `{=tex}MAE = MAE_A - MAE_B \] \[ Improvement(%) =
`\frac{MAE_A-MAE_B}{MAE_A}`{=tex}`\times100`{=tex} \]

Positif berarti MAE Model B lebih kecil. Negatif berarti memburuk. Audit
leakage OOF harus lulus sebelum interpretasi.

Output: - `data/output/experiment_results/zip_index_comparison.csv` -
`results/figures/zip_index_metrics.png` -
`results/reports/zip_index_experiment.md`

### 7.2 Eksperimen ukuran data dan runtime

Gunakan subset training bertingkat: - 25% ≈ 3.889 rows - 50% ≈ 7.778
rows - 75% ≈ 11.667 rows - 100% = 15.556 rows

Hitung ulang ukuran aktual setelah validasi. Subset harus bertingkat dan
deterministik. Untuk setiap skenario: 1. Fit preprocessing pada subset
train yang digunakan. 2. Ukur preprocessing runtime. 3. Fit XGBoost
dengan parameter tetap. 4. Ukur training runtime. 5. Opsional: evaluasi
pada test set tetap. 6. Ulangi 3 kali jika resource memungkinkan;
laporkan mean dan standard deviation. 7. Catat seed, partitions,
num_workers, CPU/RAM, Spark config, cache protocol.

\[ T\_{total}=T\_{preprocessing}+T\_{training} \]

Jangan mencampur Spark startup time pada sebagian run saja. Ukur startup
terpisah atau kecualikan secara konsisten. Local mode hanya mengukur
runtime satu device, bukan bukti skalabilitas multi-node.

Output: - `data/output/experiment_results/dataset_size_runtime.csv` -
`results/figures/dataset_size_runtime.png` -
`results/figures/dataset_size_metrics.png` -
`results/reports/dataset_size_experiment.md`

## 8. Fase 6 --- Artikel dan dokumentasi

Artikel: 1. Judul dan abstrak. 2. Pendahuluan. 3. Metode: sumber data,
HDFS, Spark, preprocessing, XGBoost Spark, literature review, tuning,
evaluasi, dua eksperimen. 4. Hasil/pembahasan: Spark SQL dari Fase 3,
hasil model, ZIP index, runtime, keterbatasan. 5. Kesimpulan. 6.
Referensi.

Jangan menulis abstrak dengan angka performa sebelum hasil final
tersedia. Kontribusi tiap anggota harus sesuai pekerjaan aktual.

README harus memuat tujuan, struktur folder, prasyarat, setup,
penempatan dataset, command eksekusi, output, keterbatasan, dan cara
reproduksi.

## 9. Screenshot terminal

Screenshot harus berasal dari terminal aktual; jangan dibuat ulang atau
memalsukan output. Gunakan Snipping Tool pada Windows atau screenshot
desktop Linux. Pastikan command, output, prompt/environment, dan konteks
terbaca. Hindari menampilkan token/password.

  ------------------------------------------------------------------------------------
  ID                      Bukti                   Lokasi
  ----------------------- ----------------------- ------------------------------------
  S01                     OS, Python, Java,       `screenshots/01_environment/`
                          CPU/RAM/disk            

  S02                     venv aktif dan Python   `screenshots/01_environment/`
                          version                 

  S03                     pip check dan versi     `screenshots/01_environment/`
                          paket                   

  S04                     SparkSession berhasil   `screenshots/03_spark/`

  S05                     SparkXGB import dan     `screenshots/03_spark/`
                          mini-fit berhasil       

  S06                     input file, row count,  `screenshots/02_input_validation/`
                          schema                  

  S07                     missing, duplicate,     `screenshots/02_input_validation/`
                          split count             

  S08                     preprocessing dan       `screenshots/03_spark/`
                          features vector         

  S09                     tiga kandidat dan       `screenshots/04_training/`
                          validation metrics      

  S10                     final training berhasil `screenshots/04_training/`

  S11                     MAE/RMSE/R² test        `screenshots/05_evaluation/`

  S12                     model dan predictions   `screenshots/05_evaluation/`
                          tersimpan               

  S13                     hasil ZIP A vs B        `screenshots/06_experiments/`

  S14                     runtime 25/50/75/100%   `screenshots/06_experiments/`

  S15                     daftar final output     `screenshots/06_experiments/`
  ------------------------------------------------------------------------------------

Buat `docs/screenshot_index.md` berisi ID, tanggal/waktu, command,
tujuan bukti, path, dan status validasi.

## 10. Constraints

### Data/metodologi

1.  Jangan ubah `sale_price` atau satuan USD.
2.  Jangan gunakan `data_split` sebagai fitur.
3.  Jangan gunakan test set untuk tuning.
4.  Jangan fit imputasi/encoding pada seluruh data.
5.  Jangan ubah split tanpa persetujuan.
6.  Jangan hapus outlier tanpa justifikasi dan log.
7.  Jangan mengarang arti fitur.
8.  Jangan one-hot encode `family_type` jika definisi count 1/2/3 telah
    diverifikasi.
9.  Jangan memaksakan monotonic constraint tanpa bukti.
10. Audit leakage `zip_price_index_oof`.

### Model/eksperimen

11. Model wajib `SparkXGBRegressor`.
12. Jangan mengganti diam-diam dengan scikit-learn XGBRegressor.
13. Jangan klaim local mode sebagai cluster multi-node.
14. Jangan klaim parameter jurnal sebagai optimum dataset NYC.
15. Simpan seed, parameter, versi, dan runtime.
16. Eksperimen ZIP: hanya fitur ZIP yang berbeda.
17. Eksperimen size: parameter model dan runtime config tetap.
18. Test set hanya untuk evaluasi sesuai protokol yang dibekukan.

### Engineering/dokumentasi

19. Jangan menimpa input.
20. Jangan simpan credential dalam source.
21. Jangan mengarang screenshot atau metrik.
22. Simpan log error dan troubleshooting.
23. Jangan finalisasi output sebelum validasi lulus.
24. Setiap output memiliki path/format konsisten.
25. Jangan upgrade/downgrade acak tanpa mencatat perubahan.

## 11. Definition of Done

-   [ ] Environment dan versi tercatat.
-   [ ] SparkSession berhasil.
-   [ ] SparkXGBRegressor import dan mini-fit berhasil.
-   [ ] Dataset lolos validasi.
-   [ ] Data contract dan family_type terkonfirmasi.
-   [ ] Preprocessing hanya fit pada training.
-   [ ] Tiga kandidat hyperparameter diuji pada validation.
-   [ ] Hyperparameter final dipilih dengan alasan tercatat.
-   [ ] Model final dilatih pada seluruh training split.
-   [ ] Test MAE, RMSE, R² tersedia.
-   [ ] Model dan preprocessing dapat di-load ulang.
-   [ ] Eksperimen ZIP index selesai.
-   [ ] Eksperimen ukuran data/runtime selesai.
-   [ ] Grafik dan laporan tersedia.
-   [ ] Screenshot S01--S15 tersedia atau alasan tidak tersedia dicatat.
-   [ ] README dan dokumentasi lengkap.
-   [ ] Tidak ada klaim tanpa output aktual.

## 12. Urutan eksekusi

``` bash
source .venv/bin/activate
python -m pip check
python -c "import pyspark, xgboost; from xgboost.spark import SparkXGBRegressor; print(pyspark.__version__, xgboost.__version__)"
python src/smoke_test.py
python src/validate_input.py
python src/preprocessing.py
python src/train_xgboost.py --mode candidate-screening
python src/train_xgboost.py --mode tune
python src/train_xgboost.py --mode final
python src/run_zip_experiment.py
python src/run_size_experiment.py
python src/evaluate.py --mode reports
```

Command di atas adalah interface yang harus disediakan agent. Jika nama
command berubah, perbarui README dan dokumen ini konsisten.

## 13. Referensi

1.  Sharma, H., Harsora, H., & Ogunleye, B. (2024). *An Optimal House
    Price Prediction Algorithm: XGBoost*. Analytics, 3(1), 30--45.
    https://doi.org/10.3390/analytics3010003
2.  Kmen, C., Navratil, G., & Giannopoulos, I. (2024). *Location,
    Location, Location: The Power of Neighborhoods for Apartment Price
    Predictions Based on Transaction Data*. ISPRS International Journal
    of Geo-Information, 13(12), 425.
    https://doi.org/10.3390/ijgi13120425
3.  Neves, F. T., Aparicio, M., & de Castro Neto, M. (2024). *The
    Impacts of Open Data and eXplainable AI on Real Estate Price
    Predictions in Smart Cities*. Applied Sciences, 14(5), 2209.
    https://doi.org/10.3390/app14052209
4.  *SHAP-Based XGBoost Approach for Determining the Drivers of Housing
    Price Variation: Evidence from Wuxi, China*. Journal of Urban
    Planning and Development (ASCE).
    https://doi.org/10.1061/JUPDDM.UPENG-6956
5.  Apache Spark. *PySpark Installation*.
    https://spark.apache.org/docs/latest/api/python/getting_started/install.html
6.  XGBoost Developers. *Distributed XGBoost with PySpark*.
    https://xgboost.readthedocs.io/en/stable/tutorials/spark_estimator.html
7.  XGBoost Developers. *Python API Reference*.
    https://xgboost.readthedocs.io/en/stable/python/python_api.html

## 14. Catatan akhir agent

Mulai dari Environment Check → Smoke Test → Input Validation. Jangan
langsung training. Prioritas adalah pipeline yang benar, reproducible,
dan terdokumentasi. Model dengan metrik bagus tetapi leakage, test-set
tuning, atau tidak dapat dijalankan ulang bukan implementasi yang valid.
