# Tahap 1 — Kerangka Artikel, Pemetaan Fakta Aktual, dan Referensi IEEE

Dokumen ini disusun menggunakan alur kerja `research-paper` sebagai cetak biru faktual dan bibliografis sebelum penulisan naskah lengkap pada Tahap 2 (`bahasa-peneliti`). Seluruh angka, nama berkas, parameter, dan metrik di bawah ini bersumber langsung dari laporan proyek terverifikasi di `docs/` dan `results/reports/`.

---

## 1. Spesifikasi Artikel Target

- **Bahasa:** Bahasa Indonesia akademik baku sesuai EYD V dan KBBI; istilah asing/teknis belum terserap dicetak miring (*italic*).
- **Gaya Sitasi:** IEEE numerik berurutan berdasarkan kemunculan pertama (`[1]`, `[2]`, dst.).
- **Target Panjang & Layout:** Maksimal 12 halaman (A4, Times New Roman 10 pt, spasi tunggal).
- **Usulan Judul:**
  > *Valuasi Properti Residensial NYC Berbasis Apache Spark dan XGBoost pada Data Transaksi 2025 dan PLUTO*

---

## 2. Rencana Kerangka Bagian per Bagian dan Pemetaan Fakta

### Bagian Awal (Front Matter)
- **Judul, Identitas Penulis, dan Afiliasi:** Placeholder terstruktur siap isi untuk penulis dan afiliasi institusi.
- **Abstrak (Target: 100–200 kata, 1 paragraf, tanpa sitasi dan tanpa singkatan tak dijelaskan):**
  - *Masalah:* Valuasi otomatis properti residensial New York City (NYC) menghadapi distribusi harga transaksi yang sangat miring ke kanan (*skewness* 11,149; rentang \$10.000 hingga \$46.000.000) serta kebutuhan pemrosesan terintegrasi lintas sumber data spasial-fiskal.
  - *Tujuan:* Mengestimasi `sale_price` hunian 1–3 keluarga secara akurat dan bebas kebocoran data menggunakan arsitektur penyimpanan *Hadoop Distributed File System* (HDFS), pemrosesan terdistribusi Apache Spark, dan `SparkXGBRegressor`, serta menguji efektivitas model regresi dua tahap dan indeks lokasi *out-of-fold*.
  - *Metode:* Data NYC Property Sales 2025 (84.693 baris) dan PLUTO 26v2 (858.312 bidang tanah) disimpan pada layer HDFS dan diintegrasikan melalui Spark dalam format Parquet, menghasilkan 19.429 transaksi valid (15.556 latih; 3.873 uji berbasis *GroupShuffleSplit* pada nomor *Borough-Block-Lot*). Pemodelan memakai *Spark Machine Learning Pipeline*, *random search* 15 percobaan, dan arsitektur dua tahap (klasifikasi ambang \$2.000.000 diikuti regressor per segmen).
  - *Hasil Utama:* Model dua tahap menurunkan *Mean Absolute Error* uji dari \$294.691 (*baseline* satu tahap) menjadi \$286.455 (penurunan 2,79%) dan menaikkan $R^2$ dari 0,5774 menjadi 0,6326 (AUC tahap klasifikasi 0,9662). Uji ablasi membuktikan fitur indeks harga kode pos *out-of-fold* menurunkan *Mean Absolute Error* uji sebesar 6,05% (\$313.249 menjadi \$294.289).
  - *Kesimpulan:* Pendekatan dua tahap dan indeks lokasi relatif memperbaiki akurasi secara konsisten, meskipun keterbatasan atribut kualitas interior masih menahan galat pada segmen ekstrem dan hunian di bawah \$500.000.
- **Kata Kunci (5 kata/frasa spesifik):** `valuasi properti`, `Apache Spark`, `XGBoost`, `regresi dua tahap`, `New York City`.

---

### 1. Pendahuluan
- **Alur Logika (sesuai `bahasa-peneliti` & `CONTEXT.md`):**
  1. **Fenomena berdata:** Pasar properti residensial NYC memiliki heterogenitas spasial dan rentang nilai transaksi ekstrem antar-*borough* (median Manhattan \$5.250.000 dibanding Staten Island \$746.875; *skewness* keseluruhan 11,149), sehingga model harga hedonik linear klasik [1] sering gagal menangkap interaksi non-linear dan ekor distribusi kanan [2]–[4].
  2. **Riset terdahulu & perbandingan lintas kota:** Tree-ensemble dan *gradient boosting* [5]–[7] mendominasi penilaian massal modern, sebagaimana dibuktikan pada studi Ames, Iowa [8], Vienna, Austria [9], Lisbon, Portugal [10], dan Wuxi, China [11]. Variasi fungsi kerugian pada distribusi miring [12], kerangka hibrida [13], integrasi hedonik spasial [14], [15], serta mesin komputasi terdistribusi Apache Spark [16], [17] menjadi pijakan teknis utama.
  3. **Celah penelitian (*research gap*):** Studi terdahulu umumnya memakai dataset statis berskala kecil atau hanya mengevaluasi model satu tahap, sementara integrasi data transaksi aktual 2025 dengan registri lahan PLUTO rentan terhadap *temporal leakage* (misalnya penggunaan nilai taksiran pajak masa depan) serta bias kompresi harga mahal dan overprediksi rumah murah.
  4. **Kebaruan & Tujuan Penelitian:** Merancang pipa pemrosesan *big data* terintegrasi berbasis HDFS dan Apache Spark (`Spark ML Pipeline` serta `SparkXGBRegressor`) dengan proteksi anti-leakage berlapis (eliminasi fitur masa depan PLUTO 2026, *GroupShuffleSplit* berbasis BBL, dan *out-of-fold ZIP price index*), membandingkan model *baseline* satu tahap melawan arsitektur *two-stage*, serta menguji kontribusi fitur lokasi relatif dan skalabilitas ukuran dataset.
- **Sitasi yang dipetakan di Bab 1:** `[1]`–`[17]`.

---

### 2. Metode Penelitian

#### 2.1 Sumber Dataset dan Akuisisi Data
- **NYC Property Sales 2025** (NYC Department of Finance via Socrata CSV API `w2pb-icbu` [18]): 84.693 transaksi periode 1 Januari–31 Desember 2025 (filter SoQL `sale_date >= '2025-01-01T00:00:00'` dan `< '2026-01-01T00:00:00'`, `$order=:id`, pagination `$limit=50000` setelah validasi metadata `columns.json`), 29 kolom, ukuran 19,79 MB.
- **PLUTO 26v2** (NYC Department of City Planning `64uk-42ks` [19]): 858.312 bidang tanah (*tax lots*), 108 kolom (diseleksi 26 kolom relevan `pluto_wanted` pada tahap pembersihan), ukuran 442,16 MB, diunduh melalui endpoint ekspor CSV resmi. Catatan temporal: PLUTO 26v2 merupakan *snapshot* lebih baru dari transaksi 2025.
- **Penyimpanan Mentah & Dataset Siap Model:** Salinan asli disimpan pada arsip lokal (`data/raw/`) dan diunggah ke layer mentah HDFS (`/nyc-property/raw/property_sales/sales_2025.csv` dan `/nyc-property/raw/pluto/pluto_26v2.csv`). Dataset siap model akhir (`nyc_housing_model_ready.csv` / `/nyc-property/processed/model_ready_candidate/`) berukuran **19.429 baris × 11 kolom**, 2.096.580 byte, SHA256 `f50d7273408fe874011988c69b68251a872737ba2dfacd714ef63bca3c80b2cb`, dengan validasi skema berstatus **PASS** (0 nilai hilang pada `sale_price` maupun `data_split`; 3 baris duplikat penuh pada proyeksi 11 kolom berada di dalam split yang sama, yaitu 2 di *train* dan 1 di *test*, tidak melintasi batas *train–test*).

#### 2.2 Arsitektur HDFS dan Pemrosesan Terdistribusi Apache Spark
- **Arsitektur Penyimpanan HDFS [20]:** Sistem penyimpanan terdistribusi dibangun dalam konfigurasi *pseudo-distributed* pada WSL2 Ubuntu 24.04 (komponen `NameNode`, `DataNode`, dan `SecondaryNameNode`, `JAVA_HOME` OpenJDK 17, `dfs.replication=1`). Struktur direktori `/nyc-property/` dibagi menjadi empat layer:
  1. `raw/`: berkas CSV sumber asli tanpa modifikasi;
  2. `staging/`: hasil *ingestion* dan *profiling* awal oleh Spark (`inferSchema=False`) berformat Parquet kolumnar;
  3. `processed/`: hasil ETL tervalidasi dalam format Parquet (`sales_clean/`, `pluto_clean/`, `sales_pluto_merged/`, dan `model_ready_candidate/`);
  4. `analytics/eda/`: luaran agregasi analitik eksploratif.
- **Lingkungan Komputasi Apache Spark [16], [21], [22]:** Seluruh pemrosesan membaca langsung via URI HDFS (`hdfs://localhost:9000/nyc-property/...`) pada WSL2 Ubuntu 24.04.5 LTS (kernel `6.18.58.1-microsoft-standard-WSL2`), Python 3.12.3, OpenJDK 17.0.21, PySpark 3.5.3 (`local[*]`, 4 *logical CPU cores*, RAM 7,6 GB, `spark.driver.memory=5g`, `spark.sql.shuffle.partitions=8`), XGBoost 2.1.4 (`xgboost.spark.SparkXGBRegressor`, `num_workers=4`), pandas 3.1.2, numpy 2.5.5, pyarrow 26.0.1, dan scikit-learn 1.9.1.
- **Spark ML Pipeline [23]:** Dataset siap-model terlebih dahulu memetakan label string `family_type` (`"1 Family"`, `"2 Family"`, `"3 Family"`) menjadi nilai numerik ordinal (`1`, `2`, `3`) pada tahap preprocessing ML, kemudian memproses `Imputer` (strategi median) → `StringIndexer(handleInvalid="keep")` → `OneHotEncoder` (pada `borough_name`) → `VectorAssembler` untuk menghasilkan vektor fitur berukuran 14 elemen (8 fitur numerik termasuk `family_type` ordinal 1/2/3 + 6 bin *one-hot* dari `borough_name` termasuk 1 bin pengaman untuk kategori tak dikenal). Seluruh *transformer* di-*fit* hanya pada data latih yang relevan (13.248 `train-core` saat tuning; 15.556 `train` penuh saat model final) untuk mencegah kebocoran statistik [24].

#### 2.3 Pembersihan Data, Integrasi BBL, dan Rekayasa Fitur Anti-Leakage
- **Pembersihan Property Sales:** Dilakukan *trim whitespace* pada seluruh kolom teks, penyaringan rentang tanggal transaksi 1 Januari–31 Desember 2025, serta ekstraksi kategori `\b(ONE|TWO|THREE)\s+FAMILY` membentuk `family_type` bertipe string (`"1 Family"`: 18.316; `"2 Family"`: 15.657; `"3 Family"`: 4.522; total 38.495 baris). Pembersihan simbol `$`, `,`, dan spasi pada `sale_price` serta penghapusan harga $\le 0$ (17.848 baris) dan transaksi non-pasar $< \$10.000$ (1.218 baris) menghasilkan **19.429 transaksi valid** (`"1 Family"`: 10.022; `"2 Family"`: 7.370; `"3 Family"`: 2.037). Sebanyak 1.069 baris di luar rentang $\log_{10}$-IQR (\$282.981–\$3.047.905) ditandai pada `price_outlier_flag` tanpa dihapus. Transaksi duplikat disaring berdasarkan kunci 5 kolom (`['bbl', 'sale_date', 'sale_price', 'address', 'apartment_number']`), sementara nilai `0` pada `land_square_feet`, `gross_square_feet`, dan `year_built` serta `year_built` di luar `[1700, 2026]` diubah menjadi `null`.
- **Pembersihan PLUTO & Validasi Kunci BBL:** Dari 108 kolom PLUTO, diseleksi 26 kolom relevan (`pluto_wanted`), dilakukan normalisasi BBL 10 digit (`^[1-5]\d{9}$`), konversi nilai `0` menjadi `null` pada `lotarea`, `bldgarea`, `numfloors`, dan `yearbuilt`, pembatasan `yearbuilt` pada `[1700, 2026]`, serta aturan deduplikasi BBL dengan memilih baris non-null terbanyak. Pada Property Sales, validasi BBL 10 digit (*Borough-Block-Lot*, 1+5+4) menemukan 64 perbedaan antara BBL bentukan dan bawaan; pencocokan ke PLUTO dan normalisasi alamat menetapkan 62 baris memakai BBL bentukan dan 2 baris memakai BBL bawaan.
- **Integrasi BBL & Pengisian Lintas Sumber:** Empat kolom PLUTO yang berbenturan nama dengan Sales diberi sufiks `_pluto` (`address_pluto`, `borough_pluto`, `latitude_pluto`, `longitude_pluto`) sebelum `LEFT JOIN` (*many-to-one*, Sales → PLUTO), yang mencocokkan 19.381 baris (*match rate* 99,75%; 48 tidak cocok). Pengisian deterministik antar-sumber (dicatat pada kolom pelacak `*_src`) mengisi kekosongan `lotarea` dari `land_square_feet` (19.155 baris), `bldgarea` dari `gross_square_feet` (18.379 baris), dan `yearbuilt` dari `year_built` (161 baris); sisa nilai hilang dipertahankan sebagai `null` tanpa imputasi statistik sebelum *split*.
- **Pencegahan Temporal Leakage & Multikolinearitas [24]:** Fitur PLUTO 2026 yang mencerminkan nilai pasca-transaksi atau redundansi tinggi dikeluarkan dari daftar fitur model: `assesstot` ($r = 0,748$), `assessland` ($r = 0,575$), `unitstotal` ($r = 0,311$, VIF = 55,18), dan `unitsres` ($r = 0,299$, VIF = 53,93).
- **Rekayasa Fitur:**
  - `family_type`: dipertahankan sebagai string kategorikal (`"1 Family"`, `"2 Family"`, `"3 Family"`) di dalam dataset hasil ETL (`model_ready_candidate/` dan `nyc_housing_model_ready.csv`) sebelum dipetakan menjadi ordinal 1/2/3 pada tahap preprocessing ML.
  - `property_age` = $2025 - \text{yearbuilt}$ (45 nilai $> 2025$ dijadikan `NaN`; 75 nilai 0 dipertahankan sebagai bangunan tahun valuasi).
  - `zip_price_index_oof`: normalisasi kode pos (`zip_norm`), rasio `100 * local_median / borough_baseline` (ambang `MIN_ZIP_COUNT = 30`; *fallback* ke median *borough* = 100 atau median global), dihitung dengan *5-fold GroupKFold* berbasis BBL pada *train* dan referensi *train* penuh untuk *test* mengikuti prinsip *out-of-fold target encoding* [25].
  - `dist_midtown_km` (Times Square: $40,7580^\circ\text{ LU}, -73,9855^\circ\text{ BB}$) dan `dist_wall_street_km` (Wall Street: $40,7074^\circ\text{ LU}, -74,0113^\circ\text{ BB}$) menggunakan formula Haversine ($R = 6371,0088\text{ km}$) dari koordinat Property Sales dengan *fallback* ke `latitude_pluto` dan `longitude_pluto`.
- **Protokol Pemisahan Data & Validasi Integrasi:** `GroupShuffleSplit` (80:20, `random_state=42`) pada BBL [26] menghasilkan **15.556 baris latih** dan **3.873 baris uji** (disertai validasi konsistensi skema dan partisi terhadap `nyc_housing_model_ready.csv`). Untuk tuning, data latih dipecah acak (`randomSplit([0.85, 0.15], seed=42)`) menjadi **13.248 `train-core`** dan **2.308 `validation`**. Nilai imputasi median pada `train-core`: `gross_square_feet` 1.800,0; `numfloors` 2,0; `property_age` 91,0; `lotarea` 2.500,0; `zip_price_index_oof` 100,0; `dist_midtown_km` 16,30 km; `dist_wall_street_km` 15,25 km; `family_type` 1,0.

#### 2.4 Pemodelan `SparkXGBRegressor` dan Arsitektur Dua Tahap
- **Tahap 1 — Candidate Screening:** Menguji 3 konfigurasi adaptasi literatur pada `train-core` → `validation`: Kandidat A (Wuxi-inspired [11]), Kandidat B (moderate), dan Kandidat C (Lisbon-inspired [10]).
- **Tahap 2 — Random Search (15 Trial, Seed 42):** Mengikuti prinsip pencarian acak Bergstra & Bengio [27] dengan objektif MAE validasi pada ruang pencarian: `n_estimators` $[200, 1200]$, `max_depth` $[3, 9]$, `learning_rate` $[0,01; 0,15]$, `min_child_weight` $[1, 12]$, `subsample` $[0,65; 1,0]$, `colsample_bytree` $[0,5; 1,0]$, `gamma` $[0,0; 0,5]$, `reg_alpha` $[0,0; 3,0]$, `reg_lambda` $[0,5; 5,0]$.
- **Model Final Baseline Satu Tahap:** Trial terbaik (#13) dengan `n_estimators=363`, `max_depth=9`, `learning_rate=0,0151`, `min_child_weight=11`, `subsample=0,798`, `colsample_bytree=0,532`, `gamma=0,191`, `reg_alpha=2,988`, `reg_lambda=2,881`, `objective="reg:squarederror"`, `seed=42`, `num_workers=4`, di-*fit* ulang pada seluruh 15.556 baris latih.
- **Arsitektur Dua Tahap (*Two-Stage*):** Untuk menekan bias rumah murah dan pemampatan harga tinggi, dibangun `SparkXGBClassifier` (300 pohon, `max_depth=6`, `learning_rate=0,03`, `subsample=0,8`, `colsample_bytree=0,7`, `reg_lambda=2,0`) memprediksi $P(\text{sale\_price} \ge \$2.000.000)$, serta dua `SparkXGBRegressor` berparameter sama seperti *baseline* pada segmen $< \$2$ juta (12.211 `train-core`; 14.360 `train` penuh) dan $\ge \$2$ juta (1.037 `train-core`; 1.196 `train` penuh). Prediksi gabungan memakai nilai harapan:
  $$\hat{y} = p_{\text{high}} \cdot \hat{y}_{\text{high}} + (1 - p_{\text{high}}) \cdot \hat{y}_{\text{low}}$$

#### 2.5 Rancangan Eksperimen Evaluasi, Ablasi, dan Skalabilitas
- **Evaluasi Model:** MAE, RMSE, $R^2$, MAPE, dan Median AE pada `test` (3.873 baris) tepat 1 kali setelah seluruh konfigurasi dibekukan pada `validation`, disertai rincian per *borough* dan per segmen harga (`<500k`, `500k–2M`, `2M–5M`, `>=5M`) serta verifikasi *reload* artefak dari disk.
- **Uji Ablasi `zip_price_index_oof`:** Membandingkan Model A (tanpa ZIP index, 8 fitur) vs Model B (dengan ZIP index, 9 fitur) pada parameter final identik, serta audit statistik distribusi (p05, median, p95, korelasi Spearman) antara *train* dan *test*.
- **Eksperimen Ukuran Dataset & Runtime:** Pengambilan subset bertingkat per *borough* pada 25% (3.890 baris), 50% (7.779 baris), 75% (11.666 baris), dan 100% (15.556 baris) masing-masing 3 ulangan dengan seed deterministik (`42 + ulangan`) dalam satu `SparkSession` untuk memisahkan overhead startup.

---

### 3. Hasil dan Pembahasan

#### 3.1 Karakteristik Dataset Hasil Integrasi dan Temuan EDA
- **Ringkasan Data & Integrasi:** EDA dijalankan pada dataset hasil integrasi `sales_pluto_merged/` (19.429 baris × 61 kolom, *match rate* PLUTO 99,75%); nilai hilang pada CSV siap model (11 kolom): 110 `gross_square_feet`, 206 `numfloors`, 56 `property_age`, 76 `lotarea`.
- **Statistik Target (`sale_price`):** Rata-rata \$1.153.128 (std \$1.256.267); minimum \$10.000; maksimum \$46.000.000; Q3 \$1.250.000; *skewness* 11,149; 63,52% (12.342 transaksi) berada di bawah \$1 juta dan 64 transaksi bernilai $\ge \$10$ juta. *(Catatan sinkronisasi angka antar-laporan: Notebook EDA melaporkan median \$899.000 dan Q1 \$690.000, sedangkan validasi PySpark `approxQuantile` melaporkan median \$898.000 dan Q25 \$689.000; perbedaan 0,1% berasal dari metode penghitungan kuantil dan dicatat eksplisit.)*
- **Tabel 1 (Disparitas Harga & Sebaran per Borough dan Tipe Keluarga):**
  - Manhattan ($n=237$, median \$5.250.000), Brooklyn ($n=5.572$, median \$1.180.000), Queens ($n=7.918$, median \$900.000), Bronx ($n=2.136$, median \$760.000), Staten Island ($n=3.566$, median \$746.875).
  - 1 Family ($n=10.022$, median \$783.375), 2 Family ($n=7.370$, median \$990.000), 3 Family ($n=2.037$, median \$1.270.000).
- **Screening Fitur Numerik, Kategorikal, dan Multikolinearitas:**
  - *Korelasi Spearman terhadap `sale_price`:* `gross_square_feet` (0,548), `numfloors` (0,234), `property_age` (0,127; median usia bangunan 92 tahun, 39,19% berusia $\ge 100$ tahun), `lotarea` (0,075); serta fitur PLUTO 2026 yang dikeluarkan dari pemodelan: `assesstot` (0,748), `assessland` (0,575), `unitstotal` (0,311), dan `unitsres` (0,299).
  - *Screening kategorikal (Eta-squared $\eta^2$ terhadap $\log_{10}(\text{sale\_price})$, kategori $< 30$ transaksi digabung):* `community_board` (0,390), `nta` (0,384), `council_district` (0,368), `zip_code` (0,365), dan `neighborhood` (0,362) — menjadi dasar pemilihan `zip_code` dibandingkan `neighborhood` untuk `zip_price_index_oof`.
  - *Uji Multikolinearitas (VIF pada 19.093 baris lengkap):* `unitstotal` (55,18) dan `unitsres` (53,93) menunjukkan redundansi ekstrem (korelasi $0,98$), sedangkan fitur terpilih memiliki VIF rendah: `gross_square_feet` (1,60), `numfloors` (1,43), `lotarea` (1,13), dan `yearbuilt` (1,03).

#### 3.2 Hasil Screening Kandidat, Random Search, dan Evaluasi Baseline vs Dua Tahap
- **Tabel 2 (Hasil Screening Kandidat pada Validation, $n=2.308$):**
  - A (Wuxi-inspired): val MAE \$284.198, val RMSE \$583.012, val $R^2$ 0,7579, *fit time* 19,1 s (19,05 s).
  - B (moderate): val MAE \$284.109, val RMSE \$593.180, val $R^2$ 0,7494, *fit time* 9,9 s (9,91 s).
  - C (Lisbon-inspired): val MAE **\$277.429**, val RMSE **\$572.932**, val $R^2$ **0,7662**, *fit time* 29,9 s (29,94 s).
- **Hasil Random Search (15 Trial):** Rentang val MAE \$271.324–\$298.579. Trial terbaik (#13, *fit time* 14,79 s) memperoleh val MAE **\$271.324**, val RMSE **\$565.660**, val $R^2$ **0,7721** (gap train–val MAE $-\$34.626$).
- **Pemilihan Arsitektur pada Validation ($n=2.308$):** Dua tahap menurunkan val MAE dari \$271.324 menjadi **\$268.443** ($+\$2.881$ atau $+1,06\%$) dan Median AE dari \$136.986 menjadi **\$133.557** ($+\$3.429$); Stage 1 mencapai AUC 0,9748 dan akurasi 0,9649 (proporsi aktual $\ge \$2$ juta: 6,89%).
- **Tabel 3 (Evaluasi Final pada Test Set, $n=3.873$ — Baseline vs Dua Tahap):**
  - MAE: \$294.691 (*baseline*) → **\$286.455** (*two-stage*, selisih $+\$8.235$ / $+2,79\%$). *(Train MAE: \$236.272 vs \$216.598).*
  - RMSE: \$984.221 → **\$917.717** (selisih $+\$66.505$).
  - $R^2$: 0,5774 → **0,6326** ($+0,0552$).
  - MAPE: 37,78% (37,8%) → **37,16%** (37,2%, $-0,62$ poin).
  - Median AE: \$133.237 → **\$130.801** (selisih $+\$2.436$).
  - Klasifikasi tahap 1 pada test: **AUC 0,9662**, **akurasi 0,9551**. Waktu latih dua tahap: preprocessing 9,6 s, classifier 23,1 s, regressor low 18,9 s, regressor high 12,6 s (vs *baseline*: preprocessing 9,9 s, training 27,4 s).
- **Tabel 4 (MAE Test per Segmen Harga & per Borough):**
  - Segmen: `<500k` ($n=321$): \$398.379 → \$396.148 ($+\$2.231$); `500k–2M` ($n=3.246$): \$171.200 → \$166.765 ($+\$4.435$); `2M–5M` ($n=251$): \$865.685 → \$845.635 ($+\$20.050$); `>=5M` ($n=55$): \$4.371.888 → \$4.158.277 ($+\$213.610$).
  - Borough: Manhattan ($n=46$): \$3.780.009 → \$3.533.278 ($+\$246.731$); Brooklyn ($n=1.120$): \$432.200 → \$427.790 ($+\$4.410$); Queens ($n=1.614$): \$200.254 → \$192.931 ($+\$7.323$); Bronx ($n=410$): \$170.040 → \$167.098 ($+\$2.942$); Staten Island ($n=683$): \$132.453 → \$128.676 ($+\$3.777$).
- **Rujukan Gambar:** `results/figures/actual_vs_predicted.png`, `results/figures/residual_distribution.png`, `results/figures/error_by_borough.png`, `results/figures/two_stage_vs_baseline.png`, `results/figures/two_stage_actual_vs_predicted.png`, `results/figures/two_stage_error_by_band.png`, `results/figures/two_stage_residual_distribution.png`.

#### 3.3 Hasil Uji Ablasi *ZIP Price Index* dan Audit Leakage
- **Tabel 5 (Ablasi `zip_price_index_oof`):**
  - Model A (8 fitur, tanpa ZIP): val MAE \$248.388, val RMSE \$447.412, val $R^2$ 0,8574; test MAE \$313.249, test RMSE \$1.000.355, test $R^2$ 0,5634.
  - Model B (9 fitur, dengan ZIP): val MAE **\$230.140**, val RMSE **\$422.056**, val $R^2$ **0,8731**; test MAE **\$294.289**, test RMSE **\$981.300**, test $R^2$ **0,5799**.
  - Selisih (A − B): **+\$18.248 (+7,35%)** pada validation dan **+\$18.960 (+6,05%)** pada test.
- **Audit Distribusi OOF:** Nilai unik 499; train ($n=15.556$): p05 = 68,07, median = 100,00, p95 = 156,78, Spearman vs `sale_price` = 0,4844; test ($n=3.873$): p05 = 67,80, median = 100,00, p95 = 157,89, Spearman vs `sale_price` = 0,5000. Korelasi dengan `dist_midtown_km` $= -0,303$ dan `dist_wall_street_km` $= -0,189$.
- **Rujukan Gambar:** `results/figures/zip_index_metrics.png`.

#### 3.4 Hasil Eksperimen Skalabilitas Ukuran Dataset dan Runtime Spark
- **Tabel 6 (Ukuran Dataset vs Runtime & Akurasi, 3 ulangan per fraksi):**
  - 25% ($3.890$ baris): prep $4,80 \pm 3,19$ s, train $17,03 \pm 5,09$ s (total 21,82 s), test MAE \$311.759, test RMSE \$1.061.997, test $R^2$ 0,5075.
  - 50% ($7.779$ baris): prep $2,55 \pm 0,39$ s, train $14,74 \pm 0,18$ s (total 17,29 s), test MAE \$302.066, test RMSE \$1.012.618, test $R^2$ 0,5514.
  - 75% ($11.666$ baris): prep $1,92 \pm 0,11$ s, train $15,11 \pm 0,71$ s (total 17,03 s), test MAE \$297.751, test RMSE \$997.615, test $R^2$ 0,5652.
  - 100% ($15.556$ baris): prep $1,63 \pm 0,37$ s, train $15,52 \pm 0,34$ s (total 17,15 s), test MAE \$296.450, test RMSE \$996.822, test $R^2$ 0,5665.
- **Temuan:** Penurunan error terbesar terjadi hingga 75% data; runtime training datar (14,74–17,03 s) karena overhead penjadwalan tugas Spark dan pembangunan 363 pohon pada 4 *core* mendominasi volume baris pada skala 15 ribu baris.
- **Rujukan Gambar:** `results/figures/dataset_size_metrics.png`, `results/figures/dataset_size_runtime.png`.

#### 3.5 Interpretasi Mendalam dan Analisis Error
- **Dampak Transaksi Ekstrem & Disparitas Spasial:** Anjloknya $R^2$ dari validasi (0,7721) ke uji (0,5774 *baseline* / 0,6326 dua tahap) dipicu oleh transaksi ekstrem hingga \$46.000.000 pada *test set* serta keterbatasan sampel Manhattan (237 total, 46 uji).
- **Analisis Segmen Bawah (`<500k`) & Keterbatasan Fitur:** Meskipun arsitektur dua tahap menekan galat keseluruhan, MAE pada segmen `<500k` tetap tinggi (\$396.148 dibanding \$398.379 pada *baseline*). Hal ini mengindikasikan bahwa variabel struktural makro dan posisi geografis saja tidak cukup membedakan properti berkualitas mewah, bersejarah, atau baru direnovasi dengan hunian berharga rendah apabila atribut kondisi interior dan kualitas bangunan tidak tersedia di dalam dataset transaksi maupun PLUTO.

---

### 4. Kesimpulan
- Ringkasan jawaban atas tujuan penelitian dan kontribusi metodologis (pipa penyimpanan HDFS dan pemrosesan terdistribusi Spark–XGBoost yang bebas kebocoran data, efektivitas dua tahap +2,79% MAE / +0,0552 $R^2$, serta nilai tambah *OOF ZIP price index* +6,05% MAE uji).
- Enam keterbatasan terukur sesuai laporan proyek: (1) tidak tersedianya ZIP/BBL/tanggal mentah di CSV model-ready sehingga audit OOF berbasis dokumentasi & statistik; (2) keterbatasan sampel Manhattan (237 baris); (3) sensitivitas RMSE/$R^2$ terhadap outlier \$46 juta; (4) eksekusi mode lokal 4-core (*pseudo-distributed* satu mesin WSL2) bukan bukti skalabilitas *cluster* multi-node; (5) 3 baris duplikat penuh pada proyeksi 11 kolom dipertahankan dalam split masing-masing; dan (6) absennya atribut kualitas interior/renovasi serta *snapshot* PLUTO 2026.
- Saran pengembangan lanjutan: pengayaan (*enrichment*) atribut kategorikal rinci (seperti kelas bangunan, kode zonasi, dan kawasan *neighborhood/NTA*) serta data teks/gambar kondisi interior properti, eksplorasi fungsi kerugian asimetris/kuantil atau transformasi target logaritmik yang dikalibrasi ulang, serta pengujian pada *cluster* Spark multi-node dengan volume transaksi lintas tahun.

### Bagian Tambahan Wajib Template
- **Ucapan Terima Kasih (*Acknowledgements*)**
- **Konflik Kepentingan (*Conflict of Interest*)**
- **Ketersediaan Data (*Data Availability*):** merujuk NYC Open Data (`w2pb-icbu`, `64uk-42ks`) serta repositori kode/artefak lokal dan HDFS proyek (`nyc_housing_model_ready.csv` dengan SHA256, `/nyc-property/` Parquet pada HDFS, `src/bigdata/`, `src/`, `results/bigdata/`, dan `results/reports/`).
- **Kontribusi Penulis (*Author Contributions*):** format CRediT (*Conceptualization, Methodology, Software, Validation, Formal analysis, Writing – original draft, Writing – review & editing*).
- **Daftar Pustaka:** 27 entri berformat IEEE.

---

## 3. Daftar Referensi Terverifikasi (Format IEEE, Berurutan Sesuai Kemunculan)

[1] S. Rosen, "Hedonic prices and implicit markets: Product differentiation in pure competition," *J. Polit. Econ.*, vol. 82, no. 1, pp. 34–55, Jan.–Feb. 1974, doi: 10.1086/260169.

[2] N. Kok, E.-L. Koponen, and C. A. Martínez-Barbosa, "Big data in real estate? From manual appraisal to automated valuation," *J. Portfolio Manag.*, vol. 43, no. 6, pp. 202–211, 2017, doi: 10.3905/jpm.2017.43.6.202.

[3] C. Wei et al., "The research development of hedonic price model-based real estate appraisal in the era of big data," *Land*, vol. 11, no. 3, p. 334, Feb. 2022, doi: 10.3390/land11030334.

[4] L. H. T. Choy and W. K. O. Ho, "The use of machine learning in real estate research," *Land*, vol. 12, no. 4, p. 740, Mar. 2023, doi: 10.3390/land12040740.

[5] E. A. Antipov and E. B. Pokryshevskaya, "Mass appraisal of residential apartments: An application of random forest for valuation and a CART-based approach for model diagnostics," *Expert Syst. Appl.*, vol. 39, no. 2, pp. 1772–1778, Feb. 2012, doi: 10.1016/j.eswa.2011.08.077.

[6] J. H. Friedman, "Greedy function approximation: A gradient boosting machine," *Ann. Stat.*, vol. 29, no. 5, pp. 1189–1232, Oct. 2001, doi: 10.1214/aos/1013203451.

[7] T. Chen and C. Guestrin, "XGBoost: A scalable tree boosting system," in *Proc. 22nd ACM SIGKDD Int. Conf. Knowl. Discov. Data Min. (KDD '16)*, San Francisco, CA, USA, Aug. 2016, pp. 785–794, doi: 10.1145/2939672.2939785.

[8] H. Sharma, H. Harsora, and B. Ogunleye, "An optimal house price prediction algorithm: XGBoost," *Analytics*, vol. 3, no. 1, pp. 30–45, 2024, doi: 10.3390/analytics3010003.

[9] C. Kmen, G. Navratil, and I. Giannopoulos, "Location, location, location: The power of neighborhoods for apartment price predictions based on transaction data," *ISPRS Int. J. Geo-Inf.*, vol. 13, no. 12, p. 425, 2024, doi: 10.3390/ijgi13120425.

[10] F. Trindade Neves, M. Aparicio, and M. de Castro Neto, "The impacts of open data and eXplainable AI on real estate price predictions in smart cities," *Appl. Sci.*, vol. 14, no. 5, p. 2209, 2024, doi: 10.3390/app14052209.

[11] Y. Ruan, Y. Qi, X. Zhang, X. Zhang, and Q. Chen, "SHAP-based XGBoost approach for determining the drivers of housing price variation: Evidence from Wuxi, China," *J. Urban Plann. Dev.*, vol. 153, no. 2, 2027, doi: 10.1061/JUPDDM.UPENG-6956.

[12] A. Hjort, J. Pensar, I. Scheel, and D. E. Sommervoll, "House price prediction with gradient boosted trees under different loss functions," *J. Property Res.*, vol. 39, no. 4, pp. 338–364, 2022, doi: 10.1080/09599916.2022.2070525.

[13] C. Zhan, Y. Liu, Z. Wu, M. Zhao, and T. W. S. Chow, "A hybrid machine learning framework for forecasting house price," *Expert Syst. Appl.*, vol. 233, Art. no. 120981, Dec. 2023, doi: 10.1016/j.eswa.2023.120981.

[14] J. R. Rico-Juan and P. Taltavull de La Paz, "Machine learning with explainability or spatial hedonics tools? An analysis of the asking prices in the housing market in Alicante, Spain," *Expert Syst. Appl.*, vol. 171, Art. no. 114590, 2021, doi: 10.1016/j.eswa.2021.114590.

[15] P.-Y. Wang, C.-T. Chen, J.-W. Su, T.-Y. Wang, and S.-H. Huang, "Deep learning model for house price prediction using heterogeneous data analysis along with joint self-attention mechanism," *IEEE Access*, vol. 9, pp. 55244–55259, 2021, doi: 10.1109/ACCESS.2021.3071306.

[16] M. Zaharia et al., "Apache Spark: A unified engine for big data processing," *Commun. ACM*, vol. 59, no. 11, pp. 56–65, Nov. 2016, doi: 10.1145/2934664.

[17] XGBoost Developers. "Distributed XGBoost with PySpark." Read the Docs. Accessed: Dec. 7, 2026. [Online]. Available: https://xgboost.readthedocs.io/en/stable/tutorials/pyspark.html

[18] NYC Department of Finance. "NYC Citywide Annualized Calendar Sales Update (w2pb-icbu)." NYC Open Data. Accessed: Dec. 7, 2026. [Online]. Available: https://data.cityofnewyork.us/d/w2pb-icbu

[19] NYC Department of City Planning. "Primary Land Use Tax Lot Output (PLUTO) (64uk-42ks)." NYC Open Data. Accessed: Dec. 7, 2026. [Online]. Available: https://data.cityofnewyork.us/City-Government/PLUTO-Primary-Land-Use-Tax-Lot-Output/64uk-42ks

[20] K. Shvachko, H. Kuang, S. Radia, and R. Chansler, "The Hadoop distributed file system," in *Proc. IEEE 26th Symp. Mass Storage Syst. Technol. (MSST)*, Incline Village, NV, USA, May 2010, pp. 1–10, doi: 10.1109/MSST.2010.5496972.

[21] M. Zaharia et al., "Resilient distributed datasets: A fault-tolerant abstraction for in-memory cluster computing," in *Proc. 9th USENIX Symp. Netw. Syst. Des. Implement. (NSDI '12)*, San Jose, CA, USA, Apr. 2012, pp. 15–28. [Online]. Available: https://www.usenix.org/conference/nsdi12/technical-sessions/presentation/zaharia

[22] X. Meng et al., "MLlib: Machine learning in Apache Spark," *J. Mach. Learn. Res.*, vol. 17, no. 34, pp. 1–7, 2016. [Online]. Available: http://www.jmlr.org/papers/v17/15-237.html

[23] Apache Software Foundation. "ML Pipelines — Spark Documentation." Apache Spark. Accessed: Dec. 7, 2026. [Online]. Available: https://spark.apache.org/docs/latest/ml-pipeline.html

[24] S. Kaufman, S. Rosset, C. Perlich, and O. Stitelman, "Leakage in data mining: Formulation, detection, and avoidance," *ACM Trans. Knowl. Discov. Data (TKDD)*, vol. 6, no. 4, Art. no. 15, pp. 1–21, Dec. 2012, doi: 10.1145/2382577.2382579.

[25] D. Micci-Barreca, "A preprocessing scheme for high-cardinality categorical attributes in classification and prediction problems," *ACM SIGKDD Explor. Newsl.*, vol. 3, no. 1, pp. 27–32, Jul. 2001, doi: 10.1145/507533.507538.

[26] F. Pedregosa et al., "Scikit-learn: Machine learning in Python," *J. Mach. Learn. Res.*, vol. 12, pp. 2825–2830, Oct. 2011. [Online]. Available: http://www.jmlr.org/papers/v12/pedregosa11a.html

[27] J. Bergstra and Y. Bengio, "Random search for hyper-parameter optimization," *J. Mach. Learn. Res.*, vol. 13, pp. 281–305, Feb. 2012. [Online]. Available: https://jmlr.csail.mit.edu/papers/v13/bergstra12a.html
