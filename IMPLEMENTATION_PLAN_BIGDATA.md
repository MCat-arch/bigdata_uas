# **Dokumen 1 — Implementation Plan Big Data**

PROYEK NYC PROPERTY XGBOOST · VERSI 1.0 · RENCANA IMPLEMENTASI

## **1. Tujuan implementasi**

Implementasi ini bertujuan membangun pipeline Big Data untuk mengelola, memproses, mengintegrasikan, dan menganalisis data properti NYC menggunakan Hadoop Distributed File System (HDFS) dan Apache Spark.

Pipeline mencakup empat tahap utama:

1. Akuisisi data dan penyimpanan menggunakan HDFS.
2. Ingestion dan profiling data menggunakan Apache Spark.
3. Pembersihan, transformasi, dan integrasi data.
4. Exploratory Data Analysis (EDA).

Hasil dari keempat tahap tersebut adalah dataset properti residensial NYC yang telah terintegrasi dan siap digunakan untuk pemodelan machine learning.

Pipeline ini akan diintegrasikan dengan implementasi Spark XGBoost yang telah selesai, tanpa mengubah model dan hasil eksperimen yang sudah ada sebelum validasi dataset dilakukan.

### **1.1 Batasan implementasi**

- HDFS menggunakan konfigurasi pseudo-distributed pada satu mesin WSL2.
- Apache Spark menggunakan PySpark 3.5.3.
- Pemrosesan dilakukan pada satu perangkat dengan konfigurasi sumber daya yang tersedia.
- Data mentah disimpan dalam format aslinya, sedangkan hasil pemrosesan disimpan dalam Parquet.
- Spark digunakan untuk pemrosesan dan agregasi data, sedangkan Python digunakan untuk visualisasi hasil EDA.
- Tidak menggunakan Kafka, Hive, Airflow, atau komponen tambahan yang tidak dibutuhkan.
- Implementasi ini tidak ditujukan untuk membuktikan skalabilitas cluster multi-node.

## **2. Kondisi proyek saat ini**

Berdasarkan inventaris folder yang diberikan, proyek sudah memiliki pipeline pemodelan dan dokumentasi eksperimen.

| Komponen                         | Kondisi                                           | Tindakan                                      |
| -------------------------------- | ------------------------------------------------- | --------------------------------------------- |
| Dataset model-ready              | Tersedia                                          | Dipertahankan sebagai baseline                |
| Dataset mentah Property Sales    | Perlu diperiksa ketersediaannya                   | Digunakan sebagai sumber utama                |
| Dataset mentah PLUTO             | Perlu diperiksa ketersediaannya                   | Digunakan sebagai sumber pendukung            |
| HDFS                             | Belum diimplementasikan                           | Dibangun                                      |
| Spark XGBoost                    | Sudah diimplementasikan                           | Dipertahankan                                 |
| Model dan pipeline preprocessing | Sudah tersedia                                    | Dipertahankan                                 |
| Eksperimen dan evaluasi          | Sudah tersedia                                    | Dipertahankan                                 |
| ETL berbasis sumber mentah       | Belum terintegrasi dalam struktur yang dijelaskan | Dibangun dan diverifikasi                     |
| EDA                              | Sudah ada laporan EDA awal                        | Dijalankan ulang dari hasil pipeline Big Data |

**Catatan:** keberadaan laporan EDA awal tidak otomatis membuktikan bahwa EDA tersebut dihasilkan dari pipeline HDFS-Spark. Kita akan membedakan EDA terdahulu dengan EDA yang dihasilkan melalui implementasi baru.

## **3. Arsitektur implementasi**

Arsitektur dirancang menggunakan tiga lapisan utama: penyimpanan, pemrosesan, dan analisis data.

**Data Sources**

NYC Property Sales 2025

PLUTO 26v2

**HDFS — Raw Layer**

Penyimpanan data mentah

**Apache Spark — Processing Layer**

Ingestion · Profiling · Cleaning · Integration · Feature Engineering

**HDFS — Processed Layer**

Curated Dataset · Parquet

**EDA and Model-ready Dataset**

Statistik · Visualisasi · Analisis

**Existing Spark XGBoost Pipeline**

Training · Tuning · Evaluation

Alur tersebut menggambarkan proses target. HDFS akan menjadi penyimpanan raw dan processed, sementara Spark menjadi mesin pemrosesan data. Hasil akhir akan dihubungkan ke pipeline pemodelan yang sudah tersedia.

## **4. Penyesuaian struktur direktori proyek**

Kita tidak perlu mengubah struktur utama proyek. Cukup menambahkan beberapa direktori yang secara khusus menangani implementasi Big Data.

Struktur yang direkomendasikan:

```
nyc-property-xgboost/
│
├── .agent/
│
├── data/
│   ├── raw/
│   │   ├── property_sales/
│   │   └── pluto/
│   │
│   ├── input/                 # Existing model-ready input
│   ├── interim/               # Existing intermediate data
│   ├── processed/
│   │   ├── sales_clean/
│   │   ├── pluto_clean/
│   │   ├── sales_pluto_merged/
│   │   └── model_ready_candidate/
│   │
│   ├── output/                # Existing model outputs
│   └── reference/
│
├── docs/
│   ├── bigdata/
│   │   ├── hdfs_setup.md
│   │   ├── data_lineage.md
│   │   └── bigdata_runbook.md
│   └── ...                    # Existing documentation
│
├── models/                    # Existing models
│
├── notebooks/                 # Existing notebooks
│
├── results/
│   ├── bigdata/
│   │   ├── logs/
│   │   ├── reports/
│   │   └── figures/
│   └── ...                    # Existing results
│
├── screenshots/
│
├── scripts/
│
└── src/
    ├── bigdata/
    │   ├── __init__.py
    │   ├── config.py
    │   ├── acquire_sources.py
    │   ├── hdfs_utils.py
    │   ├── spark_session.py
    │   ├── ingest_profile.py
    │   ├── clean_sales.py
    │   ├── clean_pluto.py
    │   ├── integrate_sales_pluto.py
    │   ├── build_features.py
    │   ├── validate_outputs.py
    │   └── run_eda.py
    │
    └── ...                    # Existing ML pipeline
```

### **Alasan penyesuaian**

- `data/raw/`: menyimpan salinan lokal file sumber asli untuk keperluan reproduksi dan validasi.
- `data/processed/`: menyimpan hasil ETL yang perlu diperiksa atau digunakan oleh pipeline lanjutan.
- `src/bigdata/`: memisahkan kode Big Data dari kode pemodelan yang sudah selesai.
- `docs/bigdata/`: dokumentasi konfigurasi dan prosedur implementasi HDFS.
- `results/bigdata/`: menyimpan hasil profiling, EDA, log, dan visualisasi.

Hasil HDFS tetap disimpan di filesystem HDFS, bukan hanya di direktori lokal tersebut. Direktori lokal berfungsi sebagai arsip sumber, keluaran yang perlu diintegrasikan, dan bahan reproduksi.

## **5. Tahap 0 — Audit awal proyek dan sumber data**

Tahap ini dilakukan sebelum instalasi HDFS. Tujuannya memastikan seluruh komponen yang sudah ada dapat dipertahankan dan sumber data yang diperlukan tersedia.

### **5.1 Pemeriksaan lingkungan**

Inventarisasi:

- Sistem operasi WSL2 Ubuntu 24.04.
- Python 3.12.3.
- OpenJDK 17.0.21.
- PySpark 3.5.3.
- Hadoop: belum ditentukan, perlu memilih versi yang kompatibel dengan Java 17.
- Kapasitas RAM dan disk yang tersedia.
- Konfigurasi Spark yang saat ini digunakan.

### **5.2 Pemeriksaan data dan dokumentasi**

Periksa keberadaan:

- File mentah NYC Property Sales 2025.
- File mentah PLUTO 26v2.
- `data/input/nyc_housing_model_ready.csv`.
- `docs/data_contract.md`.
- `docs/experiment_protocol.md`.
- `data/reference/eda_report.md`.
- `data/reference/feature_dictionary.md`.

Kemudian catat:

- Nama dan ukuran file.
- Jumlah record dan kolom.
- Tipe data.
- SHA-256 checksum.
- Sumber dan versi dataset.

### **5.3 Output**

- Inventaris sumber data.
- Inventaris lingkungan.
- Baseline checksum dan jumlah record dataset model-ready.
- Dokumentasi kondisi awal proyek.



Checkpoint 0

&#x20;Tahap berikutnya baru dimulai setelah sumber data dan artefak lama berhasil diidentifikasi.



## **6. Tahap 1 — Akuisisi data dan penyimpanan menggunakan HDFS**

### **6.1 Tujuan**

Mengumpulkan data transaksi properti dan informasi karakteristik properti dari sumber resmi, kemudian menyimpannya pada HDFS sebagai data mentah.

### **6.2 Sumber data**

| Dataset                 | Dataset ID  | Informasi                    | Ukuran historis          |
| ----------------------- | ----------- | ---------------------------- | ------------------------ |
| NYC Property Sales 2025 | `w2pb-icbu` | Transaksi penjualan properti | 84.693 baris, 29 kolom   |
| PLUTO 26v2              | `64uk-42ks` | Informasi lot dan bangunan   | 858.312 baris, 108 kolom |

Angka tersebut merupakan baseline dari proses sebelumnya. Jumlah aktual harus diperiksa kembali ketika file diunduh atau diperoleh.

Versi PLUTO harus tetap **26v2**, karena itulah versi yang digunakan dalam penelitian dan eksperimen sebelumnya.

### **6.3 Konfigurasi HDFS**

Gunakan Hadoop HDFS pseudo-distributed pada WSL2.

Komponen:

- NameNode.
- DataNode.
- SecondaryNameNode.

Konfigurasi utama:

- `JAVA_HOME`: OpenJDK 17.
- `fs.defaultFS`: URI NameNode lokal.
- `dfs.replication`: 1, karena hanya terdapat satu DataNode.
- Direktori metadata NameNode dan penyimpanan DataNode berada pada filesystem WSL2.

Hadoop version akan ditentukan setelah kompatibilitasnya diperiksa. Jangan menentukan versi hanya berdasarkan asumsi.

**Penting:** `hdfs namenode -format` hanya dilakukan pada inisialisasi pertama setelah memastikan direktori metadata baru dan belum berisi data penting. Jangan melakukan format ulang untuk mengatasi masalah operasional biasa.

### **6.4 Struktur penyimpanan HDFS**

```
/nyc-property/
│
├── raw/
│   ├── property_sales/
│   │   └── sales_2025.csv
│   │
│   └── pluto/
│       └── pluto_26v2.csv
│
├── staging/
│   ├── property_sales/
│   └── pluto/
│
├── processed/
│   ├── sales_clean/
│   ├── pluto_clean/
│   ├── sales_pluto_merged/
│   └── model_ready_candidate/
│
└── analytics/
    └── eda/
```

Catatan penamaan lokal vs HDFS: salinan lokal mengikuti konvensi Notebook 01 (`data/raw/property_sales/property_sales_2025_raw.csv` dan `data/raw/pluto/pluto_26v2_raw.csv`) sebelum diunggah ke path HDFS di atas (`sales_2025.csv` dan `pluto_26v2.csv`).

### **6.5 Prosedur implementasi**

1. Memeriksa metadata kolom (`columns.json`) dari NYC Open Data untuk memastikan ketersediaan field wajib (`sale_date` dan kolom target/kunci).
2. Mengunduh dataset dari NYC Open Data:
   - Property Sales 2025 (`w2pb-icbu`) melalui Socrata CSV API dengan filter SoQL `sale_date >= '2025-01-01T00:00:00' AND sale_date < '2026-01-01T00:00:00'`, `$order=:id`, serta pagination `$limit=50000` dan `$offset`.
   - PLUTO 26v2 (`64uk-42ks`) melalui endpoint ekspor CSV resmi.
3. Menyimpan file asli pada `data/raw/` tanpa modifikasi isi maupun tipe nilai.
4. Mencatat metadata sumber, tanggal unduh, ukuran file, jumlah baris/kolom, dan SHA-256 checksum.
5. Mengaktifkan layanan HDFS.
6. Membuat struktur direktori HDFS.
7. Mengunggah file mentah menggunakan `hdfs dfs -put`.
8. Memeriksa file menggunakan `hdfs dfs -ls` dan `hdfs dfs -du -h`.
9. Menguji pembacaan file dari HDFS.

### **6.6 Output**

- Dataset mentah tersimpan di HDFS.
- Manifest dan dokumentasi sumber data (`data_sources.md`, `data_dictionary_initial.md`, `acquisition_summary.csv`).
- Dokumentasi konfigurasi HDFS.
- Bukti operasi HDFS.



Checkpoint 1

&#x20;HDFS aktif, kedua file tersedia di HDFS, dan file dapat dibaca tanpa error.



## **7. Tahap 2 — Ingestion dan profiling menggunakan Apache Spark**

### **7.1 Tujuan**

Membaca dataset yang telah disimpan di HDFS menggunakan Apache Spark, kemudian mengidentifikasi struktur dan kualitas data sebelum proses integrasi.

### **7.2 Implementasi Spark**

Buat SparkSession pada `src/bigdata/spark_session.py`.

Spark harus dapat membaca data melalui URI HDFS, bukan melalui path lokal.

Contoh pola pembacaan:

```
sales_df = (    spark.read    .option("header", True)    .option("inferSchema", False)    .csv("hdfs://localhost:9000/nyc-property/raw/property_sales/"))pluto_df = (    spark.read    .option("header", True)    .option("inferSchema", False)    .csv("hdfs://localhost:9000/nyc-property/raw/pluto/"))
```

URI tersebut merupakan contoh dan harus mengikuti konfigurasi NameNode aktual.

### **7.3 Penetapan skema**

Gunakan skema eksplisit untuk kolom yang akan digunakan.

Hal ini penting karena:

- BBL merupakan identifier, bukan nilai numerik untuk operasi matematika.
- Block dan lot perlu mempertahankan format identitasnya.
- Kolom harga dan luas harus dikonversi menjadi numerik.
- Kolom tanggal harus diparsing menggunakan format yang benar.
- Nilai yang gagal diparsing harus dihitung, bukan diam-diam diubah menjadi null tanpa laporan.

### **7.4 Profiling data**

Lakukan analisis berikut untuk masing-masing dataset:

| Pemeriksaan       | Tujuan                                 |
| ----------------- | -------------------------------------- |
| `count()`         | Mengetahui jumlah record               |
| `printSchema()`   | Memeriksa tipe data                    |
| Missing values    | Mengidentifikasi kelengkapan data      |
| Duplicate records | Mengidentifikasi duplikasi             |
| Key uniqueness    | Memeriksa kandidat primary key         |
| `describe()`      | Statistik deskriptif numerik           |
| Invalid parsing   | Mengetahui nilai yang gagal dikonversi |

Untuk PLUTO, perhatian utama adalah keunikan BBL karena akan digunakan dalam proses join. Selain itu, karena PLUTO mentah memiliki 108 kolom, tahap ingestion/staging tetap memvalidasi skema sumber sementara tahap pembersihan memproyeksikan 26 kolom relevan (`pluto_wanted`) guna menjaga efisiensi memori WSL2.

### **7.5 Penyimpanan staging**

Setelah struktur data tervalidasi, simpan data staging dalam Parquet di HDFS.

Format Parquet dipilih karena:

- Menyimpan tipe data secara terstruktur.
- Mendukung columnar storage.
- Lebih sesuai untuk pemrosesan analitik Spark dibandingkan pembacaan CSV berulang.

### **7.6 Output**

- Spark DataFrame Property Sales.
- Spark DataFrame PLUTO.
- Data staging dalam Parquet.
- Laporan profiling kedua dataset.



Checkpoint 2

&#x20;Kedua sumber berhasil dibaca oleh Spark melalui HDFS, schema tervalidasi, dan profil data tersedia.



## **8. Tahap 3 — Pembersihan, transformasi, dan integrasi data**

### **8.1 Tujuan**

Mengintegrasikan informasi transaksi penjualan dan karakteristik properti menjadi satu dataset yang dapat digunakan untuk EDA serta pemodelan.

Tahap ini terdiri dari lima proses.

### **8.2 Pembersihan NYC Property Sales**

Langkah-langkah:

1. Melakukan *trim/strip whitespace* pada seluruh kolom teks.
2. Memfilter `sale_date` secara eksplisit pada rentang `2025-01-01` sampai `2025-12-31 23:59:59`.
3. Memilih kategori transaksi dengan pola regex `\b(ONE|TWO|THREE)\s+FAMILY` dan membentuk `family_type` (`1 Family`, `2 Family`, `3 Family`):
   - One Family Dwellings (`1 Family`).
   - Two Family Dwellings (`2 Family`).
   - Three Family Dwellings (`3 Family`).
4. Menormalisasi nama kolom, membersihkan format string harga (menghapus simbol `$`, `,`, dan spasi) sebelum konversi numerik, serta mengonversi kolom luas, unit, koordinat, dan tanggal.
5. Menghapus transaksi dengan `sale_price` tidak valid, null, nol/negatif, atau di bawah USD 10.000 sesuai aturan penelitian sebelumnya.
6. Menandai outlier harga pada kolom `price_outlier_flag` menggunakan metode `log10(sale_price)`-IQR tanpa menghapus barisnya (keputusan akhir di tahap EDA; baseline menandai 1.069 baris pada rentang wajar USD 282.981–3.047.905).
7. Membentuk BBL 10 digit dari `borough` (1 digit) + `block` (5 digit) + `lot` (4 digit) dan melakukan resolusi konflik terhadap kolom `bbl` bawaan (`given`): memeriksa keberadaan di PLUTO serta kecocokan normalisasi alamat (`norm(address)`). BBL bawaan (`given`) hanya digunakan jika (a) hanya `given` yang terdapat di PLUTO, atau (b) keduanya ada di PLUTO tetapi alamat hanya cocok dengan `given` (baseline: 64 baris berbeda, 2 memakai `given`, 62 memakai `built`). Validasi format akhir `^[1-5]\d{9}$`.
8. Menghapus duplikasi transaksi berdasarkan subset kunci 5 kolom: `['bbl', 'sale_date', 'sale_price', 'address', 'apartment_number']` (properti dengan `bbl` yang sama namun terjual >1 kali tetap dipertahankan).
9. Mengubah nilai `0` menjadi `null` pada `land_square_feet`, `gross_square_feet`, dan `year_built`, serta mengubah `year_built < 1700` atau `> 2026` menjadi `null`.

Target pembanding dari implementasi terdahulu:

| Proses                              | Jumlah record |
| ----------------------------------- | ------------- |
| Data mentah                         | 84.693        |
| Filter kategori 1/2/3 family        | 38.495        |
| Hasil filter harga dan validasi BBL | 19.429        |

Jumlah record harus dicatat setelah setiap filter agar perubahan data dapat ditelusuri.

### **8.3 Pembersihan PLUTO**

Langkah-langkah:

1. Memilih 26 kolom relevan (`pluto_wanted`): `BBL`, `borough`, `address`, `postcode`, `bldgclass`, `landuse`, `zonedist1`, `ownertype`, `lotarea`, `bldgarea`, `resarea`, `numbldgs`, `numfloors`, `unitsres`, `unitstotal`, `lotfront`, `lotdepth`, `bldgfront`, `bldgdepth`, `assessland`, `assesstot`, `yearbuilt`, `yearalter1`, `yearalter2`, `latitude`, dan `longitude`.
2. Menormalisasi `BBL` (menghapus akhiran `.0+`, karakter non-digit, padding 10 digit) dan memvalidasi format `^[1-5]\d{9}$`.
3. Mengonversi kolom numerik, mengubah nilai `0` menjadi `null` pada `lotarea`, `bldgarea`, `numfloors`, dan `yearbuilt`, serta mengubah `yearbuilt < 1700` atau `> 2026` menjadi `null`.
4. Memeriksa duplikasi `BBL`; jika terdapat BBL ganda, pilih 1 baris dengan jumlah kolom non-null terbanyak agar `BBL` unik.
5. Memeriksa missing values dan menyiapkan atribut bangunan serta lokasi.

Tidak semua kolom tersebut harus menjadi fitur model. Beberapa hanya digunakan untuk analisis EDA atau validasi.

### **8.4 Integrasi data menggunakan BBL**

Property Sales menjadi tabel utama, sedangkan PLUTO menjadi tabel pendukung.

Sebelum join, pastikan BBL pada PLUTO memiliki maksimal satu record per key dan berikan sufiks `_pluto` pada 4 kolom PLUTO yang berbenturan nama dengan Property Sales (`address`, `borough`, `latitude`, `longitude`) menjadi `address_pluto`, `borough_pluto`, `latitude_pluto`, dan `longitude_pluto` agar tidak terjadi ambiguitas kolom di Spark.

Gunakan `LEFT JOIN`:

```
merged_df = sales_df.join(    pluto_df,    on="BBL",    how="left")
```

Setelah join, lakukan pengisian terukur (*cross-source fallback*) untuk menutup nilai null pada atribut PLUTO menggunakan kolom setara dari Property Sales, serta catat sumber nilainya pada kolom pelacak `*_src` (`pluto` / `sales` / `missing`):

- `lotarea` diisi dari `land_square_feet` (`lotarea_src`).
- `bldgarea` diisi dari `gross_square_feet` (`bldgarea_src`).
- `yearbuilt` diisi dari `year_built` (`yearbuilt_src`).

Validasi hasil join:

- Jumlah baris sebelum join.
- Jumlah baris setelah join.
- Jumlah transaksi yang berhasil dicocokkan.
- Jumlah transaksi yang tidak memiliki pasangan.
- Match rate.
- Duplikasi yang muncul akibat join.
- Konsistensi lintas sumber (`year_built` vs `yearbuilt`, `land_square_feet` vs `lotarea`) dan jumlah missing sebelum/sesudah *cross-source fallback*.

Target pembanding sebelumnya:

| Hasil join             | Record |
| ---------------------- | ------ |
| Transaksi sebelum join | 19.429 |
| Match                  | 19.381 |
| Unmatched              | 48     |
| Match rate             | 99,75% |

Jika hasil implementasi baru berbeda, kita harus mencari penyebabnya.

### **8.5 Feature engineering**

Fitur yang akan dipertahankan sesuai model terdahulu:

| Fitur                 | Proses pembentukan                                      |
| --------------------- | ------------------------------------------------------- |
| `gross_square_feet`   | Luas bangunan                                           |
| `numfloors`           | Jumlah lantai                                           |
| `property_age`        | 2025 dikurangi tahun pembangunan                        |
| `lotarea`             | Luas lahan                                              |
| `family_type`         | Kategori `"1 Family"`, `"2 Family"`, `"3 Family"`       |
| `borough_name`        | Kategori borough (`Manhattan`..`Staten Island`)         |
| `zip_price_index_oof` | Indeks median harga ZIP relatif terhadap median borough |
| `dist_midtown_km`     | Jarak Haversine ke titik Midtown                        |
| `dist_wall_street_km` | Jarak Haversine ke titik Wall Street                    |

**Aturan khusus:**

- `family_type`: tetap dipertahankan sebagai string kategorikal (`"1 Family"`, `"2 Family"`, `"3 Family"`) di dataset `model_ready_candidate` agar selaras dengan Notebook 04 dan `docs/data_contract.md`. Mapping ordinal `1/2/3` dilakukan pada tahap preprocessing pipeline ML yang sudah ada.
- `property_age`: `yearbuilt > 2025` menjadi missing (`null`); nilai umur nol dipertahankan.
- `borough_name`: dibentuk dari `borough_code` (`1`=`Manhattan`, `2`=`Bronx`, `3`=`Brooklyn`, `4`=`Queens`, `5`=`Staten Island`) dan tetap berupa kategori sampai proses encoding pada pipeline model.
- Pembagian `data_split` (`train`/`test`): menggunakan `GroupShuffleSplit(n_splits=1, test_size=0.20, random_state=42)` berdasarkan `BBL` (baseline: `train` = 15.556, `test` = 3.873) agar transaksi properti yang sama tidak tersebar ke kedua split.
- `zip_price_index_oof`: normalisasi `zip_code` (`zip_norm`, hapus akhiran `.0` dan strip spasi). Pada `train`, hitung secara *out-of-fold* memakai `GroupKFold(n_splits=5)` berbasis `BBL`; pada `test`, hitung memakai seluruh data `train` agar harga `test` tidak bocor. Gunakan rumus `100 * local_median / borough_baseline` dengan `MIN_ZIP_COUNT = 30` (ZIP dengan transaksi < 30 atau tidak valid memakai `borough_baseline` sehingga bernilai `100`, atau `global_median` jika median borough tidak tersedia).
- Catatan implementasi Spark untuk split & OOF: karena PySpark tidak memiliki `GroupShuffleSplit`/`GroupKFold` dengan RNG yang identik dengan `scikit-learn`, tetapkan dan dokumentasikan apakah split dan OOF dijalankan murni di Spark (perbedaan minor partisi dicatat di *discrepancy report*) atau diselaraskan secara deterministik.
- Jarak Haversine: gunakan radius bumi `6371.0088` km; koordinat diambil dari Property Sales dengan *fallback* ke `latitude_pluto` dan `longitude_pluto` jika kosong; titik acuan Midtown/Times Square `(40.7580, -73.9855)` dan Wall Street `(40.7074, -74.0113)`.
- Fitur ditahan dari model: `assesstot`, `assessland`, `unitsres`, dan `unitstotal` tidak dimasukkan ke `model_ready_candidate` karena berasal dari snapshot PLUTO 2026 (risiko *time-leakage*) dan memiliki multikolinearitas tinggi (`unitsres`/`unitstotal`).

**Catatan penting mengenai ZIP index:** dataset model-ready lama tidak menyimpan ZIP, BBL, dan tanggal mentah. Karena itu, implementasi ulang fitur tersebut hanya dapat dilakukan secara sah jika sumber mentah dan protokol pembentukan fitur tersedia. Jika tidak, fitur tersebut harus dicatat sebagai fitur legacy dengan keterbatasan provenance, bukan direkonstruksi berdasarkan perkiraan.

### **8.6 Missing values dan outlier**

Missing values tidak langsung diimputasi secara statistik pada dataset hasil ETL.

Alasannya, pipeline model yang sudah selesai menggunakan median imputation yang di-fit pada data training. Jika imputasi statistik dilakukan sebelum split, informasi dari validation/test dapat masuk ke proses preprocessing.

Karena itu:

- Pengisian deterministik lintas sumber Sales–PLUTO (`lotarea_src`, `bldgarea_src`, `yearbuilt_src`) tetap dilakukan saat integrasi (Bab 8.4).
- Sisa missing values disimpan sebagai `null` dalam curated dataset (`model_ready_candidate`).
- Median imputation dan encoding tetap dilakukan oleh Spark ML Pipeline sesuai protokol pemodelan.
- Outlier target tidak otomatis dihapus.
- `data_split` tidak digunakan sebagai fitur model.

### **8.7 Penyimpanan hasil ETL**

Simpan hasil dalam format Parquet:

```
/nyc-property/processed/
├── sales_clean/
├── pluto_clean/
├── sales_pluto_merged/
└── model_ready_candidate/
```

Setiap output harus memiliki catatan:

- jumlah record;
- schema;
- lokasi penyimpanan;
- jumlah missing values;
- hasil validasi;
- waktu eksekusi.

### **8.8 Output**

- Dataset Property Sales bersih.
- Dataset PLUTO bersih.
- Dataset hasil integrasi.
- Dataset hasil feature engineering.
- Laporan kualitas data dan join.



Checkpoint 3

&#x20;Hasil ETL tervalidasi, tidak terjadi row explosion, dan dataset kandidat siap digunakan untuk EDA.



## **9. Tahap 4 — Exploratory Data Analysis (EDA)**

### **9.1 Tujuan**

Melakukan eksplorasi terhadap dataset hasil integrasi (`sales_pluto_merged/`) untuk memahami distribusi harga properti, karakteristik bangunan, variasi geografis, kelayakan kandidat fitur, dan hubungan antarfitur.

EDA menggunakan Apache Spark untuk agregasi dan perhitungan statistik di atas dataset hasil integrasi (61 kolom, bukan `model_ready_candidate/` yang hanya 11 kolom). Python digunakan untuk membuat visualisasi dari hasil agregasi tersebut.

### **9.2 Rancangan analisis**

| No. | Analisis                          | Tujuan                                                   | Output                     |
| --- | --------------------------------- | -------------------------------------------------------- | -------------------------- |
| 1   | Statistik deskriptif              | Memahami karakteristik numerik                           | Tabel statistik            |
| 2   | Missing values                    | Mengidentifikasi kelengkapan data                        | Tabel missing values       |
| 3   | Distribusi `sale_price`           | Mengetahui distribusi harga, 8 bin harga, dan skewness   | Bar chart dan boxplot      |
| 4   | Harga berdasarkan borough         | Membandingkan harga antarwilayah                         | Bar chart dan boxplot      |
| 5   | Harga berdasarkan family type     | Membandingkan tipe properti                              | Bar chart dan boxplot      |
| 6   | Screening numerik & kategorikal   | Menilai hubungan Spearman (numerik) & $\eta^2$ (kategori)| Tabel ranking screening    |
| 7   | Korelasi & multikolinearitas      | Memeriksa korelasi Spearman & VIF antarprediktor         | Heatmap dan tabel VIF      |
| 8   | Analisis outlier                  | Mengidentifikasi transaksi ekstrem (`log10-IQR` & IQR)   | Boxplot dan statistik IQR  |
| 9   | Hubungan luas, tahun, dan lantai  | Memahami pola karakteristik fisik terhadap harga         | Scatter plot log-log/semilog|
| 10  | Distribusi `property_age`         | Memahami umur bangunan dan proporsi usia $\ge$ 100 tahun | Histogram dan ringkasan    |

### **9.3 Detail analisis**

**A. Statistik deskriptif**

Hitung:

- Count.
- Mean.
- Median.
- Standard deviation.
- Minimum.
- Maximum.
- Q1 dan Q3.

Untuk `sale_price`, median dan kuartil penting karena distribusi harga memiliki skewness tinggi.

**B. Missing values**

Hitung jumlah dan persentase missing values pada setiap fitur.

Tujuannya menentukan kelengkapan dataset dan mendukung keputusan preprocessing.

**C. Distribusi harga**

Analisis:

- Pengelompokan 8 rentang harga (`< $500 ribu` hingga `$10 juta atau lebih`) dan bar chart.
- Boxplot (dibatasi sampai P95 dengan `showfliers=False` untuk keterbacaan visual tanpa menghapus data).
- Skewness.
- Distribusi transaksi berdasarkan rentang harga.

Harga transaksi ekstrem tidak langsung dihapus karena dapat merepresentasikan properti bernilai tinggi yang valid.

**D. Analisis berdasarkan borough dan family type**

Bandingkan jumlah transaksi, median harga, rata-rata, Q1, dan Q3 berdasarkan borough serta tipe properti.

**E. Screening fitur, korelasi, dan multikolinearitas**

- **Fitur numerik:** gunakan korelasi Spearman terhadap `sale_price` (termasuk fitur yang hanya dibahas di EDA seperti `assesstot`, `assessland`, `unitsres`, `unitstotal`). Nyatakan metode secara eksplisit dan jangan menyebutnya korelasi Pearson.
- **Fitur kategorikal:** hitung **Eta-squared ($\eta^2$)** terhadap `log10(sale_price)` dengan menggabungkan kategori yang memiliki kurang dari 30 transaksi ke `"Kategori jarang"` (dasar pemilihan `zip_code` dibanding `neighborhood`).
- **Multikolinearitas:** hitung **Variance Inflation Factor (VIF)** pada prediktor numerik (`lotarea`, `gross_square_feet`, `yearbuilt`, `numfloors`, `unitsres`, `unitstotal`).

**F. Analisis outlier**

Selaraskan analisis outlier dengan `price_outlier_flag` dari Tahap 3A yang menggunakan **`log10(sale_price)`-IQR**, serta sertakan perhitungan IQR linear standar sebagai pembanding bila diperlukan:

\\[ IQR=Q_3-Q_1 \\]

\\[ Lower=Q_1-1.5(IQR) \\]

\\[ Upper=Q_3+1.5(IQR) \\]

Hasil digunakan untuk identifikasi dan pembahasan, bukan otomatis sebagai aturan penghapusan data.

**G. Hubungan karakteristik fisik dan `property_age`**

- Scatter plot `lotarea` dan `gross_square_feet` terhadap `sale_price` ditampilkan pada skala **log-log**.
- Scatter plot `yearbuilt` (rentang `1700–2025`) dan `numfloors` terhadap `sale_price` ditampilkan pada skala **semilog-Y**.
- Hitung ringkasan statistik dan histogram `property_age` (termasuk jumlah dan persentase bangunan berusia $\ge$ 100 tahun).

### **9.4 Implementasi teknis**

- Spark membaca curated Parquet `sales_pluto_merged/` (61 kolom) dari HDFS.
- Agregasi dilakukan menggunakan Spark DataFrame.
- Tabel agregat dikumpulkan ke Pandas jika ukurannya kecil dan diperlukan untuk visualisasi (termasuk perhitungan VIF pada data numerik bersih).
- Visualisasi disimpan sebagai PNG.
- Ringkasan analisis disimpan dalam laporan Markdown.

Hindari memanggil `toPandas()` terhadap seluruh dataset jika analisis cukup dilakukan menggunakan agregasi Spark.

### **9.5 Output**

```
results/bigdata/
├── reports/
│   └── eda_report.md
│
├── figures/
│   ├── sale_price_distribution.png
│   ├── sale_price_by_borough.png
│   ├── sale_price_by_family_type.png
│   ├── feature_correlation.png
│   ├── sale_price_outliers.png
│   └── feature_relationships.png
│
└── logs/
    └── eda_execution.log
```



Checkpoint 4

&#x20;EDA report dan visualisasi berhasil dihasilkan dari dataset hasil ETL, dengan sumber data dan metode perhitungan yang terdokumentasi.



## **10. Integrasi dengan pipeline Machine Learning yang sudah ada**

Ini merupakan tahap penghubung antara pipeline Big Data baru dengan pipeline XGBoost yang sudah selesai.

**Prinsip utama: jangan langsung mengganti dataset lama.**

Dataset hasil ETL baru disimpan sebagai:

`data/processed/model_ready_candidate/`

Kemudian dibandingkan dengan:

`data/input/nyc_housing_model_ready.csv`

### **10.1 Pemeriksaan konsistensi**

| Komponen       | Yang diperiksa                                                                                                   |
| -------------- | ---------------------------------------------------------------------------------------------------------------- |
| Jumlah baris   | Apakah sama dengan 19.429                                                                                        |
| Target         | Nilai `sale_price`                                                                                               |
| Fitur          | Nama dan jumlah fitur                                                                                            |
| Tipe data      | Numerik dan kategorikal                                                                                          |
| Missing values | Jumlah null setiap fitur                                                                                         |
| Family type    | String kategorikal `"1 Family"` / `"2 Family"` / `"3 Family"` (mapping ordinal 1/2/3 terjadi di pipeline ML)     |
| Borough        | Kategori yang tersedia                                                                                           |
| ZIP index      | Provenance, parameter (`MIN_ZIP_COUNT=30`, `GroupKFold(5)`), dan toleransi perbedaan minor RNG Spark vs sklearn  |
| Duplikasi      | Konsistensi record (bedakan 3 duplikat penuh pada proyeksi 11 kolom di `data_contract.md` vs duplikat mentah)    |
| Split          | Konsistensi pemisahan `GroupShuffleSplit` berdasarkan `BBL` (catat perbedaan minor jika RNG Spark berbeda)      |

### **10.2 Kriteria keputusan**

Ada tiga kemungkinan:

1. **Identik atau ekuivalen:** dataset baru dapat diintegrasikan dengan pipeline model lama.
2. **Berbeda tetapi dapat dijelaskan:** dokumentasikan perbedaan dan tentukan apakah ada perubahan metodologi.
3. **Berbeda tanpa penjelasan:** jangan gunakan dataset baru untuk mengklaim reproduksi hasil model terdahulu.

Apabila dataset baru tidak identik, model lama tetap menjadi hasil resmi penelitian sampai perubahan disetujui dan dampaknya dievaluasi.

### **10.3 Output**

- Discrepancy report.
- Dataset kandidat yang tervalidasi.
- Dokumentasi hubungan pipeline Big Data dan pipeline Machine Learning.

## **11. Rencana eksekusi dan checkpoint**

| Urutan | Tahap                   | Kriteria selesai                                  |
| ------ | ----------------------- | ------------------------------------------------- |
| 0      | Audit proyek            | File, lingkungan, dan baseline teridentifikasi    |
| 1      | Setup HDFS dan akuisisi | File mentah tersimpan dan terbaca melalui HDFS    |
| 2      | Spark ingestion         | Profil kedua dataset tersedia                     |
| 3A     | Cleaning sumber         | Aturan cleaning dan jumlah record tervalidasi     |
| 3B     | Integrasi BBL           | Join tervalidasi tanpa row explosion              |
| 3C     | Feature engineering     | Definisi fitur dan kualitas output tervalidasi    |
| 4      | EDA                     | Report dan visualisasi tersedia                   |
| 5      | Integrasi dataset       | Dataset baru dibandingkan dengan input model lama |

**Aturan pengerjaan:** satu tahap diselesaikan dan diperiksa terlebih dahulu sebelum melanjutkan ke tahap berikutnya. Jangan menjalankan seluruh pipeline sekaligus sebelum masing-masing bagian teruji.

## **12. Logging dan reproducibility**

Setiap proses implementasi harus mencatat:

- Waktu mulai dan selesai.
- Versi software.
- Input dan output path.
- Konfigurasi Spark.
- Jumlah record sebelum dan sesudah transformasi.
- Jumlah missing values.
- Jumlah duplikasi.
- Hasil validasi.
- Status eksekusi.

Simpan log pada `results/bigdata/logs/`.

Screenshot terminal dapat digunakan sebagai bukti tambahan, tetapi log eksekusi dan output terstruktur menjadi bukti utama.

## **13. Risiko implementasi**

| Risiko                                     | Mitigasi                                                           |
| ------------------------------------------ | ------------------------------------------------------------------ |
| Ketidakcocokan Hadoop dan Java             | Verifikasi kompatibilitas sebelum instalasi                        |
| WSL2 kehabisan RAM/disk                    | Batasi penggunaan resource dan hindari cache yang tidak diperlukan |
| Kehilangan metadata HDFS                   | Jangan melakukan format ulang NameNode                             |
| Kesalahan pembentukan BBL                  | Validasi padding dan komponen identifier                           |
| Duplikasi BBL di PLUTO                     | Audit key sebelum join                                             |
| Row explosion                              | Validasi jumlah baris setelah join                                 |
| Data leakage ZIP index                     | OOF berdasarkan subset training                                    |
| Dataset baru berbeda dari model-ready lama | Discrepancy report sebelum integrasi                               |
| Klaim Big Data berlebihan                  | Nyatakan batas single-node secara eksplisit                        |

## **14. Definisi selesai**

Implementasi Big Data tahap 1–4 dinyatakan selesai apabila:

1. HDFS berhasil dioperasikan.
2. Data mentah berhasil disimpan dan dibaca melalui HDFS.
3. Spark berhasil melakukan ingestion dan profiling.
4. Cleaning dan integrasi data dapat direproduksi.
5. Validasi BBL dan hasil join terdokumentasi.
6. Curated dataset tersimpan dalam Parquet.
7. EDA dapat dijalankan dari hasil ETL.
8. Dataset kandidat dibandingkan dengan dataset model-ready sebelumnya.
9. Seluruh hasil didukung log, konfigurasi, dan output aktual.

## **15. Tracking dokumen dan pekerjaan**

**Status dokumen**

Dokumen 1 — Implementation Plan Big Data

Selesai disusun

Dokumen 2 — Kerangka Artikel dan Referensi

Belum disusun

**Status implementasi**

Audit proyek

Belum dimulai

HDFS dan akuisisi

Belum dimulai

Spark ingestion

Belum dimulai

ETL dan integrasi

Belum dimulai

EDA

Belum dimulai

Model XGBoost

Sudah selesai

