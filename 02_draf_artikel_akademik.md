# Valuasi Properti Residensial NYC Berbasis Apache Spark dan XGBoost pada Data Transaksi 2025 dan PLUTO

**[Nama Penulis Pertama]¹, [Nama Penulis Kedua]²**

¹[Program Studi / Departemen, Fakultas, Universitas, Kota, Negara]  
²[Program Studi / Departemen, Fakultas, Universitas, Kota, Negara]  
*Korespondensi: [email@institusi.ac.id]*

## Abstrak

Estimasi harga jual properti residensial di New York City menghadapi tantangan distribusi harga transaksi yang miring ke kanan (*right-skewed*) dengan nilai *skewness* sebesar 11,149 pada rentang \$10.000 hingga \$46.000.000. Penelitian ini mengembangkan model estimasi harga jual hunian satu hingga tiga keluarga menggunakan Apache Spark dan algoritma *Extreme Gradient Boosting* (XGBoost). Data transaksi penjualan tahun 2025 sebanyak 84.693 baris diintegrasikan dengan data bidang tanah *Primary Land Use Tax Lot Output* (PLUTO) versi 26v2 sebanyak 858.312 baris menggunakan kunci *Borough-Block-Lot* (BBL). Proses integrasi dan penyaringan menghasilkan 19.429 transaksi valid yang dibagi menjadi 15.556 data latih dan 3.873 data uji memakai *GroupShuffleSplit* berbasis BBL. Pemodelan menerapkan *Spark Machine Learning Pipeline*, optimasi *random search* sebanyak 15 percobaan, serta perbandingan model regresi satu tahap (*baseline*) melawan regresi dua tahap (*two-stage*) berambang \$2.000.000. Pada set uji, model dua tahap menghasilkan *Mean Absolute Error* (MAE) sebesar \$286.455 atau lebih rendah 2,79% dibandingkan *baseline* sebesar \$294.691, menaikkan koefisien determinasi dari 0,5774 menjadi 0,6326, serta mencapai *Area Under the Curve* (AUC) klasifikasi sebesar 0,9662. Uji ablasi menunjukkan penambahan indeks harga kode pos *out-of-fold* menurunkan MAE uji sebesar 6,05%, sedangkan tidak adanya atribut kualitas interior masih membatasi estimasi pada segmen transaksi ekstrem.

**Kata kunci:** valuasi properti, Apache Spark, XGBoost, regresi dua tahap, New York City

## 1. Pendahuluan

Pasar properti residensial New York City (NYC) menunjukkan heterogenitas harga yang lebar antarwilayah administratif (*borough*) disertai distribusi transaksi yang sangat miring ke kanan. Analisis awal terhadap data transaksi hunian satu hingga tiga keluarga di NYC tahun 2025 dalam penelitian ini memperlihatkan rentang harga jual dari \$10.000 hingga \$46.000.000 dengan nilai *skewness* sebesar 11,149, sementara median harga di Manhattan mencapai \$5.250.000 dibandingkan \$746.875 di Staten Island. Dalam kondisi distribusi seperti ini, model harga hedonik linear klasik [1] bertumpu pada asumsi hubungan parametrik yang aditif dan stasioner, sehingga memerlukan spesifikasi bentuk fungsional secara manual untuk menangkap interaksi non-linear antara atribut fisik bangunan, jarak ke pusat ekonomi, serta segmentasi subpasar lokal. Sebaliknya, kerangka *automated valuation model* (AVM) berbasis *machine learning* [2], [3] mampu mempelajari pola non-linear dan interaksi fitur multiskala secara langsung dari data transaksi serta registri lahan perkotaan [4].

Studi empiris valuasi properti berbasis *machine learning* terbagi ke dalam tiga kelompok temuan utama. Pada kelompok pertama, algoritma *tree ensemble* seperti *Random Forest* [5] dan *gradient boosting* [6], khususnya *Extreme Gradient Boosting* (XGBoost) [7], konsisten melampaui model linear pada data tabular properti karena ketahanannya terhadap interaksi non-linear dan nilai hilang. Konsistensi akurasi itu dilaporkan melalui penyetelan regularisasi pohon di Ames [8], penekanan bobot faktor lingkungan (*neighborhood*) pada 83.527 transaksi apartemen di Vienna [9], pemakaian *learning rate* rendah pada data terbuka perkotaan di Lisbon [10], serta pemetaan faktor pendorong harga di Wuxi [11]. Pada kelompok kedua, tantangan sebaran harga miring diatasi lewat variasi *loss function* untuk *gradient boosted trees* [12], kerangka hibrida berbasis *stacking* [13], serta integrasi fitur hedonik spasial dan mekanisme *attention* guna menangani data heterogen [14], [15]. Sementara pada kelompok ketiga, pemisahan penyimpanan dan pemrosesan memori-terdistribusi melalui Apache Spark [16] beserta integrasi `SparkXGBRegressor` [17] memfasilitasi eksekusi pipa *machine learning* terpadu pada dataset properti bervolume besar.

Walaupun ketiga kelompok temuan tersebut sudah mapan, masih terdapat tiga celah metodologis dalam pemodelan valuasi residensial NYC terkini. Celah pertama menyangkut integrasi data dan pemrosesan, karena studi terdahulu [8], [9], [10], [11] umumnya mengolah dataset statis berkapasitas memori tunggal tanpa membangun pipa integrasi relasional *end-to-end* di atas penyimpanan terdistribusi *Hadoop Distributed File System* (HDFS) [18] dan Apache Spark [16], [17] antara catatan transaksi dan data kadaster lahan. Celah kedua berkaitan dengan pengendalian risiko *temporal leakage* [19], yakni potensi masuknya variabel pascatransaksi (seperti nilai taksiran pajak tahun berikutnya dan jumlah unit pascarenovasi) ketika data penjualan digabungkan dengan basis data pajak atau lahan versi lebih baru, di samping risiko kebocoran partisi akibat transaksi berulang pada bidang tanah identik dan pengodean lokasi (*target encoding*) tanpa prosedur *out-of-fold* [20]. Celah ketiga terletak pada keterbatasan regresi satu tahap berobjektif galat kuadrat dalam menangani ekor distribusi kanan [12], [13], yang cenderung memampatkan estimasi harga pada segmen mewah sekaligus menyisakan bias pada hunian berharga rendah, sehingga efektivitas komparatif arsitektur *two-stage* pada data NYC tahun 2025 perlu diuji secara terukur.

Untuk menutup ketiga celah integrasi, kebocoran data, dan pemodelan dua tahap itu, penelitian ini bertujuan merancang serta mengevaluasi pipa valuasi properti residensial NYC yang reproduktif dengan empat kontribusi yang diverifikasi melalui eksperimen: (1) mengintegrasikan data NYC Property Sales tahun 2025 [21] dan PLUTO versi 26v2 [22] berbasis kunci *Borough-Block-Lot* (BBL) di atas arsitektur HDFS [18] serta *Spark Machine Learning Pipeline* [23] dengan kendali anti-kebocoran berlapis melalui eliminasi fitur *temporal leakage* [19], pemisahan *GroupShuffleSplit* berbasis BBL [24], dan indeks harga kode pos *out-of-fold* [20]; (2) membandingkan secara kuantitatif kinerja model *baseline* satu tahap `SparkXGBRegressor` [17] melawan arsitektur *two-stage* berambang \$2.000.000 pada set uji tunggal memakai *Mean Absolute Error* (MAE), *Root Mean Squared Error* (RMSE), koefisien determinasi ($R^2$), *Mean Absolute Percentage Error* (MAPE), dan *Median Absolute Error* (Median AE); (3) mengukur kontribusi fitur lokasi relatif melalui uji ablasi `zip_price_index_oof`; serta (4) mengevaluasi profil akurasi dan waktu eksekusi Spark mode lokal empat inti pada variasi ukuran data latih dari 25% hingga 100%.

## 2. Metode Penelitian

### 2.1 Sumber Dataset dan Akuisisi Data

Penelitian ini memadukan dua sumber data publik resmi pemerintah Kota New York. Sumber pertama adalah dataset transaksi *NYC Citywide Annualized Calendar Sales Update* dengan pengenal `w2pb-icbu` dari NYC Department of Finance [21]. Akuisisi data dilakukan melalui Socrata CSV API menggunakan penyaringan SoQL untuk rentang transaksi 1 Januari sampai 31 Desember 2025 (`sale_date >= '2025-01-01T00:00:00'` dan `sale_date < '2026-01-01T00:00:00'`), pengurutan deterministik `$order=:id`, serta paginasi `$limit=50000` sesudah validasi metadata `columns.json`. Data mentah penjualan yang diperoleh berjumlah 84.693 baris dan 29 kolom dengan ukuran berkas 19,79 MB.

Sumber kedua adalah dataset *Primary Land Use Tax Lot Output* (PLUTO) versi 26v2 dengan pengenal `64uk-42ks` dari NYC Department of City Planning [22]. Berkas ekspor CSV resmi PLUTO memuat 858.312 bidang tanah (*tax lots*) dan 108 kolom dengan ukuran 442,16 MB. Karena PLUTO 26v2 merupakan potret kondisi (*snapshot*) tahun 2026 yang lebih baru daripada transaksi tahun 2025, seluruh atribut penilaian pajak dan atribut pascatransaksi diawasi ketat selama tahap seleksi fitur. Salinan mentah kedua dataset diarsipkan secara lokal pada direktori `data/raw/` lalu diunggah ke lapisan mentah HDFS pada jalur `/nyc-property/raw/property_sales/sales_2025.csv` dan `/nyc-property/raw/pluto/pluto_26v2.csv`.

Setelah proses pembersihan, integrasi, dan penyaringan fitur selesai, dataset siap model (`nyc_housing_model_ready.csv`) berjumlah 19.429 baris dan 11 kolom dengan ukuran 2.096.580 byte dan sidik jari SHA256 `f50d7273408fe874011988c69b68251a872737ba2dfacd714ef63bca3c80b2cb`. Validasi masukan otomatis mencatat status lolos penuh (*PASS*) tanpa nilai hilang pada kolom target `sale_price` maupun kolom partisi `data_split`. Tiga baris duplikat penuh yang ditemukan pada proyeksi 11 kolom berada di dalam partisi yang sama, yaitu dua baris pada partisi latih dan satu baris pada partisi uji, sehingga tidak melintasi batas evaluasi.

### 2.2 Arsitektur HDFS dan Pemrosesan Terdistribusi Apache Spark

Infrastruktur penyimpanan dibangun di atas arsitektur HDFS [18] dalam konfigurasi *pseudo-distributed* pada lingkungan WSL2 Ubuntu 24.04.5 LTS (kernel `6.18.58.1-microsoft-standard-WSL2`) dengan komponen `NameNode`, `DataNode`, dan `SecondaryNameNode` berjalan di atas OpenJDK 17.0.21 dan faktor replikasi `dfs.replication=1`. Direktori utama `/nyc-property/` diorganisasikan ke dalam empat lapisan berjenjang: `raw/` untuk berkas CSV mentah tanpa modifikasi, `staging/` untuk hasil pemuatan awal Spark (`inferSchema=False`) dalam format kolumnar Parquet, `processed/` untuk keluaran proses ETL tervalidasi (`sales_clean/`, `pluto_clean/`, `sales_pluto_merged/`, dan `model_ready_candidate/`), serta `analytics/eda/` untuk luaran agregasi eksploratif.

Seluruh komputasi membaca data langsung melalui URI `hdfs://localhost:9000/nyc-property/...` menggunakan Apache Spark [16], [25] versi PySpark 3.5.3 pada mode `local[*]` dengan alokasi 4 *logical CPU cores*, RAM sistem 7,6 GB, `spark.driver.memory=5g`, `spark.sql.shuffle.partitions=8`, Python 3.12.3, XGBoost 2.1.4 (`xgboost.spark.SparkXGBRegressor` dengan `num_workers=4`) [17], pandas 3.1.2, numpy 2.5.5, pyarrow 26.0.1, dan scikit-learn 1.9.1. Pemilihan mode lokal empat inti ini melayani verifikasi alur kerja terdistribusi secara reproduktif pada satu mesin, bukan sebagai pembuktian skalabilitas *cluster* multi-node.

Pada tahap prapemrosesan pembelajaran mesin berbasis Spark MLlib [26] dan *Spark ML Pipeline* [23], nilai string kolom `family_type` (`"1 Family"`, `"2 Family"`, `"3 Family"`) terlebih dahulu dipetakan secara eksplisit menjadi bilangan bulat ordinal 1, 2, dan 3. Pipa transformasi kemudian merangkai komponen `Imputer` dengan strategi median, `StringIndexer` (`handleInvalid="keep"`), `OneHotEncoder` pada kolom kategorikal `borough_name`, serta `VectorAssembler` untuk menyusun vektor fitur berukuran 14 elemen. Kedelapan fitur numerik (termasuk `family_type`) digabungkan dengan enam bin *one-hot* dari lima kategori *borough* ditambah satu bin pengaman kategori tak dikenal. Untuk mencegah kebocoran distribusi statistik [19], seluruh *transformer* hanya di-*fit* pada himpunan data latih yang sesuai (13.248 baris `train-core` selama penyetelan hiperparameter dan 15.556 baris `train` penuh saat pelatihan model final).

### 2.3 Pembersihan Data, Integrasi BBL, dan Rekayasa Fitur Anti-Leakage

Proses pembersihan data transaksi diawali dengan pemangkasan spasi berlebih (*trim whitespace*) pada seluruh kolom teks, penguncian rentang tanggal penjualan tahun 2025, serta ekstraksi kategori hunian melalui ekspresi reguler `\b(ONE|TWO|THREE)\s+FAMILY`. Penyaringan kategori hunian tersebut menyisakan 38.495 transaksi yang terdiri atas 18.316 hunian satu keluarga, 15.657 hunian dua keluarga, dan 4.522 hunian tiga keluarga. Pembersihan karakter mata uang pada `sale_price` yang diikuti pembuangan 17.848 transaksi bernilai nol atau negatif serta 1.218 transaksi non-pasar di bawah \$10.000 menghasilkan 19.429 transaksi valid (10.022 hunian satu keluarga, 7.370 dua keluarga, dan 2.037 tiga keluarga). Sebanyak 1.069 transaksi di luar pagar $\log_{10}$-IQR (\$282.981 sampai \$3.047.905) ditandai pada kolom `price_outlier_flag` tanpa dihapus agar keutuhan variasi pasar tetap terjaga. Duplikasi transaksi disaring berdasar kunci lima kolom (`bbl`, `sale_date`, `sale_price`, `address`, `apartment_number`), sedangkan nilai `0` pada `land_square_feet`, `gross_square_feet`, dan `year_built` serta tahun bangun di luar rentang `[1700, 2026]` diubah menjadi `null`.

Pada data PLUTO 26v2, sebanyak 26 kolom relevan (`pluto_wanted`) diseleksi dari 108 kolom awal. Kunci BBL 10 digit dinormalisasi agar mematuhi pola `^[1-5]\d{9}$`, nilai nol pada `lotarea`, `bldgarea`, `numfloors`, dan `yearbuilt` dikonversi menjadi `null`, nilai `yearbuilt` dibatasi pada `[1700, 2026]`, dan duplikat BBL diselesaikan dengan mempertahankan baris yang memiliki jumlah nilai non-null terbanyak. Validasi kunci BBL 10 digit (1 digit *borough*, 5 digit blok, dan 4 digit persil) pada data transaksi menemukan 64 perbedaan antara BBL bentukan dan BBL bawaan. Pencocokan silang terhadap alamat di PLUTO menetapkan 62 baris memakai BBL bentukan dan 2 baris memakai BBL bawaan. Sebelum penggabungan `LEFT JOIN` (*many-to-one* dari Sales ke PLUTO), empat kolom yang berbenturan nama diberi sufiks `_pluto` (`address_pluto`, `borough_pluto`, `latitude_pluto`, `longitude_pluto`). Penggabungan menghasilkan kecocokan pada 19.381 baris atau *match rate* sebesar 99,75 persen, sedangkan 48 baris tidak menemukan pasangan di PLUTO. Kekosongan atribut struktural kemudian diisi secara deterministik antar-sumber dengan mencatat asalnya pada kolom `*_src`, yaitu `lotarea` dari `land_square_feet` sebanyak 19.155 baris, `bldgarea` dari `gross_square_feet` sebanyak 18.379 baris, dan `yearbuilt` dari `year_built` sebanyak 161 baris. Sisa nilai hilang dibiarkan sebagai `null` hingga tahap imputasi setelah pemisahan data.

Pencegahan *temporal leakage* [19] dan multikolinearitas dilakukan dengan menyingkirkan atribut PLUTO 2026 yang merefleksikan taksiran nilai pascatransaksi atau redundansi struktural tinggi, meliputi `assesstot` (korelasi Spearman $r = 0,748$), `assessland` ($r = 0,575$), `unitstotal` ($r = 0,311$, VIF = 55,18), dan `unitsres` ($r = 0,299$, VIF = 53,93). Rekayasa fitur kemudian menghasilkan empat variabel baru:
1. `property_age` dihitung sebagai $2025 - \text{yearbuilt}$, dengan 45 nilai tahun di atas 2025 diubah menjadi `NaN` sementara 75 nilai bernilai 0 pada dataset siap model dipertahankan sebagai bangunan tahun valuasi.
2. `zip_price_index_oof` dibentuk dengan menormalisasi kode pos (`zip_norm`) lalu menghitung rasio $100 \times (\text{median lokal} / \text{baseline borough})$ dengan syarat minimum `MIN_ZIP_COUNT = 30` transaksi per kode pos (jika kurang, kembali ke median *borough* bernilai 100 atau median global). Mengikuti prinsip *out-of-fold target encoding* [20], indeks ini dihitung memakai *5-fold GroupKFold* berbasis BBL pada data latih, sedangkan data uji merujuk statistik data latih penuh.
3. `dist_midtown_km` dan `dist_wall_street_km` menghitung jarak geodetik ke Times Square ($40,7580^\circ\text{ LU}, -73,9855^\circ\text{ BB}$) dan Wall Street ($40,7074^\circ\text{ LU}, -74,0113^\circ\text{ BB}$) memakai formula Haversine ($R = 6371,0088\text{ km}$) dari koordinat transaksi atau koordinat PLUTO sebagai cadangan.
4. `family_type` dipertahankan sebagai string kategorikal hingga keluaran ETL (`model_ready_candidate/` dan `nyc_housing_model_ready.csv`) sebelum dipetakan menjadi 1, 2, dan 3 saat prapemrosesan model.

Pemisahan data dilakukan menggunakan `GroupShuffleSplit` (rasio 80:20, `random_state=42`) [24] berbasis kunci BBL agar properti identik tidak muncul sekaligus di partisi latih dan uji. Hasil pembagian terdiri atas 15.556 baris latih dan 3.873 baris uji. Selama tahap penyetelan hiperparameter, himpunan latih dipecah acak melalui `randomSplit([0.85, 0.15], seed=42)` menjadi 13.248 baris `train-core` dan 2.308 baris `validation`. Nilai imputasi median yang dipelajari hanya dari `train-core` adalah 1.800,0 untuk `gross_square_feet`, 2,0 untuk `numfloors`, 91,0 untuk `property_age`, 2.500,0 untuk `lotarea`, 100,0 untuk `zip_price_index_oof`, 16,30 km untuk `dist_midtown_km`, 15,25 km untuk `dist_wall_street_km`, dan 1,0 untuk `family_type`.

### 2.4 Pemodelan `SparkXGBRegressor` dan Arsitektur Dua Tahap

Penyetelan model *baseline* satu tahap dijalankan melalui dua fase berurutan tanpa menyentuh set uji. Fase pertama adalah *candidate screening* pada `train-core` dan `validation` terhadap tiga konfigurasi adaptasi literatur: Kandidat A terinspirasi studi Wuxi [11] (`n_estimators=200`, `max_depth=6`, `learning_rate=0,10`, `min_child_weight=4`, `subsample=0,80`, `colsample_bytree=0,80`, `gamma=0,10`, `reg_alpha=0,0`, `reg_lambda=1,0`), Kandidat B moderat (`n_estimators=500`, `max_depth=4`, `learning_rate=0,05`, `min_child_weight=5`, `subsample=0,80`, `colsample_bytree=0,80`, `gamma=0,10`, `reg_alpha=0,0`, `reg_lambda=1,5`), dan Kandidat C terinspirasi studi Lisbon [10] (`n_estimators=1000`, `max_depth=8`, `learning_rate=0,02`, `min_child_weight=8`, `subsample=0,72`, `colsample_bytree=0,60`, `gamma=0,20`, `reg_alpha=1,0`, `reg_lambda=2,0`).

Fase kedua menerapkan *random search* [27] sebanyak 15 percobaan (`seed=42`) dengan fungsi objektif memperkecil *Mean Absolute Error* (MAE) pada `validation`. Ruang pencarian mencakup `n_estimators` $[200, 1200]$, `max_depth` $[3, 9]$, `learning_rate` $[0,01; 0,15]$, `min_child_weight` $[1, 12]$, `subsample` $[0,65; 1,0]$, `colsample_bytree` $[0,5; 1,0]$, `gamma` $[0,0; 0,5]$, `reg_alpha` $[0,0; 3,0]$, dan `reg_lambda` $[0,5; 5,0]$. Konfigurasi unggulan dari percobaan ke-13 (`n_estimators=363`, `max_depth=9`, `learning_rate=0,0151`, `min_child_weight=11`, `subsample=0,798`, `colsample_bytree=0,532`, `gamma=0,191`, `reg_alpha=2,988`, `reg_lambda=2,881`, `objective="reg:squarederror"`, `seed=42`, `num_workers=4`) kemudian dibekukan dan dilatih ulang pada seluruh 15.556 baris latih sebagai model *baseline* final.

Untuk mengatasi dua kelemahan umum regresi satu tahap pada distribusi harga miring, yaitu bias prediksi berlebih pada hunian murah dan pemampatan harga mewah, penelitian ini mengembangkan arsitektur dua tahap (*two-stage*). Tahap pertama menggunakan `SparkXGBClassifier` (300 pohon, `max_depth=6`, `learning_rate=0,03`, `subsample=0,8`, `colsample_bytree=0,7`, `reg_lambda=2,0`) untuk mengestimasi probabilitas transaksi bernilai $\ge \$2.000.000$. Tahap kedua melatih dua `SparkXGBRegressor` dengan parameter identik seperti model *baseline* secara terpisah pada segmen di bawah \$2.000.000 (12.211 baris `train-core`; 14.360 baris `train` penuh) dan segmen $\ge \$2.000.000$ (1.037 baris `train-core`; 1.196 baris `train` penuh). Prediksi akhir dihitung sebagai nilai harapan tertimbang probabilitas kelas alih-alih klasifikasi keras, menurut Persamaan (1):

$$\hat{y} = p_{\text{high}} \cdot \hat{y}_{\text{high}} + (1 - p_{\text{high}}) \cdot \hat{y}_{\text{low}} \tag{1}$$

dengan $p_{\text{high}}$ menyatakan probabilitas transaksi masuk ke segmen $\ge \$2.000.000$, $\hat{y}_{\text{high}}$ prediksi regressor segmen tinggi, dan $\hat{y}_{\text{low}}$ prediksi regressor segmen rendah. Arsitektur dua tahap diuji lebih dulu pada set `validation` sebelum dilatih pada data latih penuh dan diuji satu kali pada `test`.

### 2.5 Rancangan Eksperimen Evaluasi, Ablasi, dan Skalabilitas

Kinerja model *baseline* dan dua tahap dievaluasi tepat satu kali pada 3.873 baris `test` memakai lima metrik, yaitu MAE, *Root Mean Squared Error* (RMSE), koefisien determinasi ($R^2$), *Mean Absolute Percentage Error* (MAPE), dan *Median Absolute Error* (Median AE). Laporan evaluasi dilengkapi pemecahan galat per *borough* dan per empat pita harga (`<500k`, `500k–2M`, `2M–5M`, `>=5M`), serta uji pemuatan ulang seluruh artefak model dari penyimpanan disk untuk memverifikasi kesesuaian prediksi.

Kontribusi fitur lokasi relatif diuji melalui eksperimen ablasi yang membandingkan Model A (8 fitur tanpa `zip_price_index_oof`) melawan Model B (9 fitur dengan `zip_price_index_oof`) menggunakan konfigurasi parameter final dan pembagian data yang seragam. Karena dataset siap model tidak menyertakan kode pos dan tanggal transaksi mentah, audit kepatuhan *out-of-fold* dilakukan dengan membandingkan kuantil (persentil ke-5, median, persentil ke-95) serta korelasi Spearman antara partisi latih dan uji. Selanjutnya, eksperimen skalabilitas ukuran dataset mengambil sampel bertingkat per *borough* pada proporsi 25% (3.890 baris), 50% (7.779 baris), 75% (11.666 baris), dan 100% (15.556 baris) masing-masing tiga ulangan dengan `seed` deterministik (`42 + ulangan`) di dalam satu `SparkSession` yang sama. Pengukuran mencatat waktu prapemrosesan, waktu pelatihan, serta metrik akurasi terhadap set uji tetap.

## 3. Hasil dan Pembahasan

### 3.1 Karakteristik Dataset Hasil Integrasi dan Temuan EDA

Integrasi data Sales tahun 2025 dan PLUTO 26v2 pada lapisan `processed/` menghasilkan 19.429 baris transaksi valid pada 61 kolom (`sales_pluto_merged/`), dengan tingkat kecocokan (*match rate*) sebesar 99,75 persen. Pada proyeksi siap model berisi 11 kolom, nilai hilang hanya tersisa pada empat atribut struktural, yaitu 110 baris pada `gross_square_feet`, 206 baris pada `numfloors`, 56 baris pada `property_age`, dan 76 baris pada `lotarea`. Variabel target `sale_price` memiliki rata-rata \$1.153.128 (simpangan baku \$1.256.267), nilai minimum \$10.000, nilai maksimum \$46.000.000, dan kuartil ketiga \$1.250.000. Sebanyak 12.342 transaksi atau 63,52 persen bernilai di bawah \$1.000.000, sedangkan 64 transaksi bernilai $\ge \$10.000.000$, menghasilkan kemencengan (*skewness*) ekstrem sebesar 11,149. Sebagai catatan sinkronisasi laporan, analisis eksploratif awal di *notebook* mencatat median \$899.000 (Q1 \$690.000), sementara fungsi `approxQuantile` PySpark pada validasi masukan mencatat median \$898.000 (Q25 \$689.000), dengan selisih di bawah 0,15 persen akibat perbedaan metode interpolasi kuantil.

Tabel 1 memperlihatkan disparitas median harga jual berdasarkan *borough* dan tipe keluarga hunian. Median harga jual di Manhattan (\$5.250.000) tercatat tujuh kali lipat lebih tinggi dibandingkan Staten Island (\$746.875) dan Bronx (\$760.000), meskipun porsi transaksi Manhattan hanya mencapai 1,22 persen dari seluruh dataset ($n = 237$). Berdasarkan tipe hunian, median harga meningkat konsisten seiring jumlah unit keluarga, dari \$783.375 pada hunian satu keluarga menjadi \$1.270.000 pada hunian tiga keluarga.

**Tabel 1.** Sebaran jumlah transaksi dan median `sale_price` menurut *borough* dan tipe hunian ($N = 19.429$).

| Kategori | Subkelompok | Jumlah Transaksi ($n$) | Proporsi (%) | Median `sale_price` (USD) |
| --- | --- | ---: | ---: | ---: |
| *Borough* | Manhattan | 237 | 1,22 | 5.250.000 |
| *Borough* | Brooklyn | 5.572 | 28,68 | 1.180.000 |
| *Borough* | Queens | 7.918 | 40,75 | 900.000 |
| *Borough* | Bronx | 2.136 | 10,99 | 760.000 |
| *Borough* | Staten Island | 3.566 | 18,35 | 746.875 |
| Tipe Hunian | 1 Family | 10.022 | 51,58 | 783.375 |
| Tipe Hunian | 2 Family | 7.370 | 37,93 | 990.000 |
| Tipe Hunian | 3 Family | 2.037 | 10,48 | 1.270.000 |

Hasil analisis korelasi Spearman terhadap `sale_price` menunjukkan hubungan paling kuat pada `gross_square_feet` ($r = 0,548$), diikuti `numfloors` ($r = 0,234$), `property_age` ($r = 0,127$, dengan median usia bangunan 92 tahun dan 39,19 persen properti berusia $\ge 100$ tahun), serta `lotarea` ($r = 0,075$). Fitur PLUTO 2026 yang dikeluarkan guna mencegah *temporal leakage* tercatat berkorelasi lebih tinggi atau redundan, yaitu `assesstot` ($r = 0,748$) dan `assessland` ($r = 0,575$), sementara `unitstotal` dan `unitsres` berkorelasi $0,98$ satu sama lain dengan nilai *Variance Inflation Factor* (VIF) masing-masing 55,18 dan 53,93 pada 19.093 baris lengkap. Sebaliknya, empat fitur fisik yang dipertahankan mencatat VIF rendah: `gross_square_feet` (1,60), `numfloors` (1,43), `lotarea` (1,13), dan `yearbuilt` (1,03). Pada tahap *screening* fitur kategorikal menggunakan nilai *Eta-squared* ($\eta^2$) terhadap $\log_{10}(\text{sale\_price})$ (kategori di bawah 30 transaksi digabung), indeks `community_board` (0,390), `nta` (0,384), `council_district` (0,368), `zip_code` (0,365), dan `neighborhood` (0,362) menunjukkan daya jelaskan setara, sehingga `zip_code` dipilih sebagai basis pembentukan `zip_price_index_oof` karena cakupannya lebih stabil daripada `neighborhood`.

### 3.2 Hasil Screening Kandidat, Random Search, dan Evaluasi Baseline vs Dua Tahap

Pengujian tiga kandidat awal pada himpunan `validation` ($n = 2.308$) menempatkan Kandidat C (*Lisbon-inspired*) sebagai konfigurasi dengan MAE validasi terendah. Ringkasan kinerja ketiga kandidat dirangkum pada Tabel 2.

**Tabel 2.** Hasil *candidate screening* pada set `validation` ($n = 2.308$, dilatih pada `train-core` $n = 13.248$).

| Kandidat | Val MAE (USD) | Val RMSE (USD) | Val $R^2$ | Waktu Latih (s) |
| --- | ---: | ---: | ---: | ---: |
| A (*Wuxi-inspired*) | 284.198 | 583.012 | 0,7579 | 19,05 |
| B (*Moderate*) | 284.109 | 593.180 | 0,7494 | 9,91 |
| C (*Lisbon-inspired*) | **277.429** | **572.932** | **0,7662** | 29,94 |

Penyetelan *random search* sebanyak 15 percobaan menghasilkan rentang MAE validasi antara \$271.324 sampai \$298.579. Percobaan ke-13 (`n_estimators=363`, `max_depth=9`, `learning_rate=0,0151`) mencapai MAE validasi terendah sebesar \$271.324 (RMSE \$565.660, $R^2$ 0,7721, waktu latih 14,79 detik) dengan selisih MAE latih–validasi sebesar $-\$34.626$. Kombinasi kedalaman pohon 9 dengan *learning rate* rendah dan regularisasi kuat (`reg_alpha=2,988`, `reg_lambda=2,881`) selaras dengan pola studi Lisbon [10], tetapi jumlah pohon jauh lebih kecil sehingga waktu latih lebih efisien. Sebelum evaluasi uji, perbandingan arsitektur pada set `validation` memperlihatkan model dua tahap menurunkan MAE dari \$271.324 menjadi \$268.443 (membaik \$2.881 atau 1,06 persen) dan Median AE dari \$136.986 menjadi \$133.557 (membaik \$3.429), dengan kinerja klasifikasi tahap pertama mencapai AUC 0,9748 dan akurasi 0,9649 pada proporsi aktual segmen $\ge \$2.000.000$ sebesar 6,89 persen.

Evaluasi tunggal pada set `test` ($n = 3.873$) membuktikan konsistensi keunggulan arsitektur dua tahap sebagaimana disajikan pada Tabel 3. Seluruh metrik utama membaik pada model dua tahap dibandingkan model *baseline* satu tahap.

**Tabel 3.** Perbandingan kinerja akhir model *baseline* satu tahap dan model dua tahap pada set `test` ($n = 3.873$).

| Metrik Evaluasi | *Baseline* Satu Tahap | Model Dua Tahap | Selisih (*Baseline* − Dua Tahap) |
| --- | ---: | ---: | ---: |
| MAE (USD) | 294.691 | **286.455** | +8.235 (+2,79%) |
| RMSE (USD) | 984.221 | **917.717** | +66.505 |
| $R^2$ | 0,5774 | **0,6326** | +0,0552 |
| MAPE (%) | 37,78 | **37,16** | −0,62 poin |
| Median AE (USD) | 133.237 | **130.801** | +2.436 |

Pada set uji, klasifikasi tahap pertama (`SparkXGBClassifier`) meraih nilai AUC sebesar 0,9662 dan akurasi 0,9551. Dari sisi komputasi, pelatihan *baseline* membutuhkan 9,9 detik prapemrosesan dan 27,4 detik pelatihan estimator, sedangkan model dua tahap membutuhkan 9,6 detik prapemrosesan, 23,1 detik pelatihan classifier, 18,9 detik regressor segmen rendah, dan 12,6 detik regressor segmen tinggi. Seluruh artefak kedua model berhasil dimuat ulang dari disk dan menghasilkan prediksi konsisten pada pemeriksaan silang. Sebaran prediksi terhadap nilai aktual serta residu model *baseline* ditampilkan pada Gambar 1 dan Gambar 2, sedangkan distribusi galat per *borough* diperlihatkan pada Gambar 3.

![Sebaran nilai aktual terhadap prediksi model baseline pada set uji](results/figures/actual_vs_predicted.png)
**Gambar 1.** Perbandingan nilai aktual dan prediksi harga jual model *baseline* satu tahap pada set uji ($n = 3.873$).

![Distribusi residu model baseline pada set uji](results/figures/residual_distribution.png)
**Gambar 2.** Distribusi residu prediksi model *baseline* satu tahap pada set uji.

![Perbandingan galat per borough pada model baseline](results/figures/error_by_borough.png)
**Gambar 3.** Profil MAE dan RMSE model *baseline* per *borough* pada set uji.

Rincian perbandingan kinerja per segmen harga dan per *borough* antara model *baseline* dan model dua tahap dirangkum pada Tabel 4. Perbaikan MAE terjadi merata di seluruh empat pita harga dan seluruh lima *borough*, dengan penurunan absolut terbesar pada segmen $\ge \$5.000.000$ (turun \$213.610) dan di Manhattan (turun \$246.731). Visualisasi komparatif kedua arsitektur dapat diamati pada Gambar 4, Gambar 5, Gambar 6, dan Gambar 7.

**Tabel 4.** Perbandingan MAE set uji per segmen harga dan per *borough* ($n = 3.873$).

| Pengelompokan | Kategori | $n$ Uji | *Baseline* MAE (USD) | Dua Tahap MAE (USD) | Perbaikan MAE (USD) |
| --- | --- | ---: | ---: | ---: | ---: |
| Segmen Harga | `< 500k` | 321 | 398.379 | 396.148 | +2.231 |
| Segmen Harga | `500k–2M` | 3.246 | 171.200 | 166.765 | +4.435 |
| Segmen Harga | `2M–5M` | 251 | 865.685 | 845.635 | +20.050 |
| Segmen Harga | `>= 5M` | 55 | 4.371.888 | 4.158.277 | +213.610 |
| *Borough* | Manhattan | 46 | 3.780.009 | 3.533.278 | +246.731 |
| *Borough* | Brooklyn | 1.120 | 432.200 | 427.790 | +4.410 |
| *Borough* | Queens | 1.614 | 200.254 | 192.931 | +7.323 |
| *Borough* | Bronx | 410 | 170.040 | 167.098 | +2.942 |
| *Borough* | Staten Island | 683 | 132.453 | 128.676 | +3.777 |

![Perbandingan metrik model dua tahap terhadap baseline](results/figures/two_stage_vs_baseline.png)
**Gambar 4.** Perbandingan langsung metrik evaluasi model dua tahap dan *baseline* satu tahap pada set uji.

![Sebaran nilai aktual terhadap prediksi model dua tahap](results/figures/two_stage_actual_vs_predicted.png)
**Gambar 5.** Perbandingan nilai aktual dan prediksi harga jual model dua tahap pada set uji.

![Perbandingan galat per pita harga pada model dua tahap](results/figures/two_stage_error_by_band.png)
**Gambar 6.** Profil MAE model dua tahap dibandingkan *baseline* pada setiap pita harga uji.

![Distribusi residu model dua tahap pada set uji](results/figures/two_stage_residual_distribution.png)
**Gambar 7.** Distribusi residu prediksi model dua tahap pada set uji.

### 3.3 Hasil Uji Ablasi *ZIP Price Index* dan Audit Leakage

Eksperimen ablasi mengukur dampak penghilangan fitur `zip_price_index_oof` menggunakan konfigurasi hiperparameter final yang identik. Seperti tercantum pada Tabel 5 dan divisualisasikan pada Gambar 8, kehadiran indeks harga kode pos memperbaiki seluruh metrik baik pada validasi maupun pengujian. Pada set validasi, MAE turun dari \$248.388 (Model A, 8 fitur) menjadi \$230.140 (Model B, 9 fitur), atau membaik \$18.248 (7,35 persen). Pada set uji, MAE turun dari \$313.249 menjadi \$294.289 atau membaik \$18.960 (6,05 persen), disertai peningkatan $R^2$ uji dari 0,5634 menjadi 0,5799.

**Tabel 5.** Hasil uji ablasi fitur `zip_price_index_oof` pada parameter model final identik.

| Model | Jumlah Fitur | Val MAE (USD) | Val RMSE (USD) | Val $R^2$ | Test MAE (USD) | Test RMSE (USD) | Test $R^2$ |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| A (tanpa ZIP index) | 8 | 248.388 | 447.412 | 0,8574 | 313.249 | 1.000.355 | 0,5634 |
| B (dengan ZIP index) | 9 | **230.140** | **422.056** | **0,8731** | **294.289** | **981.300** | **0,5799** |

Audit statistik terhadap 499 nilai unik `zip_price_index_oof` memperlihatkan konsistensi distribusi antara himpunan latih ($n = 15.556$) dan uji ($n = 3.873$). Pada data latih, persentil ke-5 tercatat 68,07, median 100,00, persentil ke-95 sebesar 156,78, dan korelasi Spearman terhadap `sale_price` sebesar 0,4844; pada data uji, nilai persentil ke-5 tercatat 67,80, median 100,00, persentil ke-95 sebesar 157,89, dan korelasi Spearman 0,5000. Indeks ini berkorelasi negatif dengan jarak ke pusat ekonomi (`dist_midtown_km` $r = -0,303$ dan `dist_wall_street_km` $r = -0,189$), sesuai perilaku harga lokasi relatif. Karena dataset siap model tidak menyertakan kode pos atau tanggal transaksi mentah, bukti bebas kebocoran bergantung pada protokol kode *5-fold GroupKFold* dan verifikasi statistik distribusi di atas.

![Perbandingan metrik model dengan dan tanpa ZIP price index](results/figures/zip_index_metrics.png)
**Gambar 8.** Dampak penambahan `zip_price_index_oof` terhadap MAE, RMSE, dan $R^2$ pada set validasi serta set uji.

### 3.4 Hasil Eksperimen Skalabilitas Ukuran Dataset dan Runtime Spark

Pengaruh ukuran data latih terhadap akurasi dan waktu eksekusi pada mode lokal empat inti dirangkum pada Tabel 6 dan ditunjukkan oleh Gambar 9 serta Gambar 10. Penambahan sampel latih dari 25 persen (3.890 baris) hingga 100 persen (15.556 baris) menurunkan MAE uji secara bertahap dari \$311.759 menjadi \$296.450 dan menaikkan $R^2$ uji dari 0,5075 menjadi 0,5665, dengan lonjakan efisiensi akurasi paling terasa hingga fraksi 75 persen (\$297.751; $R^2$ 0,5652).

**Tabel 6.** Rata-rata waktu komputasi ($\pm$ simpangan baku, 3 ulangan) dan akurasi set uji berdasarkan fraksi data latih.

| Fraksi | Baris Latih | Prapemrosesan (s) | Pelatihan (s) | Total (s) | Test MAE (USD) | Test RMSE (USD) | Test $R^2$ |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 25% | 3.890 | 4,80 $\pm$ 3,19 | 17,03 $\pm$ 5,09 | 21,82 | 311.759 | 1.061.997 | 0,5075 |
| 50% | 7.779 | 2,55 $\pm$ 0,39 | 14,74 $\pm$ 0,18 | 17,29 | 302.066 | 1.012.618 | 0,5514 |
| 75% | 11.666 | 1,92 $\pm$ 0,11 | 15,11 $\pm$ 0,71 | 17,03 | 297.751 | 997.615 | 0,5652 |
| 100% | 15.556 | 1,63 $\pm$ 0,37 | 15,52 $\pm$ 0,34 | 17,15 | 296.450 | 996.822 | 0,5665 |

Waktu pelatihan estimator bertahan datar di kisaran 14,74 sampai 17,03 detik di seluruh fraksi ukuran data, sedangkan waktu prapemrosesan pada fraksi 25 persen tampak sedikit lebih tinggi (4,80 detik) akibat efek pemanasan awal eksekusi di dalam sesi Spark yang sama. Pola waktu latih yang cenderung konstan menandakan bahwa pada skala 15 ribu baris dan empat inti CPU, komponen biaya utama berasal dari *overhead* penjadwalan tugas Spark serta konstruksi 363 pohon `SparkXGBRegressor`, bukan volume baris data. Karena pengujian berlangsung dalam mode lokal satu perangkat, angka tersebut mencerminkan perilaku eksekusi lokal dan belum dapat dijadikan klaim skalabilitas *cluster* multi-node.

![Grafik perubahan metrik uji berdasarkan ukuran dataset](results/figures/dataset_size_metrics.png)
**Gambar 9.** Kurva penurunan galat dan peningkatan $R^2$ pada set uji seiring penambahan fraksi data latih.

![Grafik waktu prapemrosesan dan pelatihan berdasarkan ukuran dataset](results/figures/dataset_size_runtime.png)
**Gambar 10.** Profil waktu prapemrosesan dan pelatihan Spark terhadap variasi ukuran data latih pada mode lokal empat inti.

### 3.5 Interpretasi Mendalam dan Analisis Error

Penurunan nilai $R^2$ dari 0,7721 pada set validasi menjadi 0,5774 pada set uji untuk model *baseline* (dan 0,6326 untuk model dua tahap) berakar dari sensitivitas metrik berbasis kuadrat terhadap segelintir transaksi ekstrem di partisi uji, termasuk satu penjualan senilai \$46.000.000. Pada set uji, 55 transaksi segmen $\ge \$5.000.000$ dan 46 transaksi Manhattan menyumbang proporsi galat kuadratik yang jauh melampaui ribuan transaksi kelas menengah. Ketika diukur menggunakan metrik yang tahan terhadap pencilan, yakni Median AE, model *baseline* dan model dua tahap mencatat galat tipikal masing-masing \$133.237 dan \$130.801 pada set uji, selaras dengan kinerja set validasi sebesar \$136.986 dan \$133.557.

Dari sisi sebaran spasial, Manhattan hanya memiliki 237 baris transaksi (46 baris pada set uji) dengan rentang harga yang sangat lebar, sehingga algoritma berbasis pohon kekurangan kepadatan sampel untuk membedakan rumah bandar (*townhouse*) mewah secara presisi. Sementara itu, meskipun model dua tahap berhasil mengurangi galat absolut di seluruh segmen, bias pada segmen harga di bawah \$500.000 ($n = 321$) tetap bertahan tinggi dengan MAE \$396.148 dibandingkan \$398.379 pada model *baseline*. Fakta ini mengindikasikan bahwa fitur struktural makro (luas bangunan, luas lahan, jumlah lantai, usia bangunan, tipe keluarga) dan posisi geografis saja tidak mampu membedakan hunian yang mengalami kerusakan interior atau berada di lokasi mikro kurang menguntungkan dari properti berluas serupa di segmen menengah. Tanpa variabel kondisi interior, riwayat renovasi, atau kualitas konstruksi yang absen baik pada data transaksi maupun registri PLUTO, pemisahan arsitektur regresi hanya menghasilkan perbaikan inkremental sebesar 2,79 persen pada MAE uji.

## 4. Kesimpulan

Penelitian ini membangun pipa valuasi properti residensial NYC berbasis penyimpanan HDFS, Apache Spark, dan `SparkXGBRegressor` pada 19.429 transaksi tahun 2025 yang terintegrasi dengan PLUTO 26v2 (*match rate* 99,75 persen). Penerapan strategi anti-kebocoran berlapis yang membuang atribut masa depan PLUTO 2026, mengisolasi partisi uji melalui *GroupShuffleSplit* berbasis BBL, serta menghitung `zip_price_index_oof` secara *5-fold GroupKFold* menghasilkan kerangka evaluasi yang konsisten. Pada pengujian tunggal terhadap 3.873 data uji, arsitektur regresi dua tahap dengan klasifikasi ambang \$2.000.000 menurunkan MAE dari \$294.691 (*baseline* satu tahap) menjadi \$286.455 (membaik 2,79 persen), menekan RMSE dari \$984.221 menjadi \$917.717, dan meningkatkan $R^2$ dari 0,5774 menjadi 0,6326, didukung kinerja klasifikasi tahap pertama dengan AUC 0,9662 dan akurasi 0,9551. Uji ablasi membuktikan bahwa fitur indeks harga kode pos *out-of-fold* menyumbang penurunan MAE uji sebesar 6,05 persen (\$313.249 menjadi \$294.289).

Enam keterbatasan metodologi dicatat secara terbuka sebagai dasar penafsiran hasil. Pertama, ketiadaan kolom kode pos, BBL, dan tanggal transaksi mentah pada berkas `nyc_housing_model_ready.csv` membatasi audit *out-of-fold* pada dokumentasi alur kerja dan konsistensi statistik distribusi. Kedua, jumlah sampel Manhattan sangat terbatas (237 transaksi) sehingga tingkat galat pada *borough* ini tidak sebanding dengan wilayah lain. Ketiga, transaksi ekstrem hingga \$46.000.000 di set uji mendominasi angka RMSE dan $R^2$, sehingga MAE dan Median AE lebih representatif bagi galat tipikal. Keempat, eksekusi berjalan pada konfigurasi *pseudo-distributed* mode lokal empat inti di WSL2 dan tidak membuktikan skalabilitas *cluster* multi-node. Kelima, tiga baris duplikat penuh pada proyeksi 11 kolom dipertahankan di dalam partisi masing-masing tanpa menyeberangi batas latih–uji. Keenam, ketiadaan atribut kualitas interior dan kondisi renovasi pada data transaksi maupun *snapshot* PLUTO 2026 menahan perbaikan galat pada segmen harga di bawah \$500.000. Pengembangan selanjutnya diarahkan pada pengayaan atribut kategorikal rinci seperti kelas bangunan saat transaksi, kode zonasi, dan kawasan *Neighborhood Tabulation Area*, integrasi data teks atau citra kondisi interior, eksplorasi fungsi kerugian asimetris atau transformasi target logaritmik terkalibrasi, serta pengujian pada *cluster* Spark multi-node menggunakan rekaman transaksi lintas tahun.

## Ucapan Terima Kasih

Penulis mengucapkan terima kasih kepada Pemerintah Kota New York melalui NYC Department of Finance dan NYC Department of City Planning atas penyediaan akses data terbuka NYC Property Sales dan PLUTO yang mendukung keterbukaan serta reproduksibilitas penelitian ini.

## Konflik Kepentingan

Penulis menyatakan bahwa tidak terdapat konflik kepentingan finansial maupun non-finansial yang memengaruhi pelaksanaan, analisis, ataupun pelaporan hasil penelitian ini.

## Ketersediaan Data

Data sumber primer tersedia secara publik melalui portal NYC Open Data untuk dataset *NYC Citywide Annualized Calendar Sales Update* (`w2pb-icbu`) dan *Primary Land Use Tax Lot Output* (`64uk-42ks`). Dataset siap model (`nyc_housing_model_ready.csv`, SHA256 `f50d7273408fe874011988c69b68251a872737ba2dfacd714ef63bca3c80b2cb`), struktur berkas Parquet HDFS `/nyc-property/`, kode sumber pipa Spark dan Big Data (`src/` dan `src/bigdata/`), serta seluruh laporan evaluasi (`results/reports/` dan `results/bigdata/`) terdokumentasi di dalam repositori proyek.

## Kontribusi Penulis

**[Nama Penulis Pertama]:** *Conceptualization, Methodology, Software, Validation, Formal analysis, Writing - original draft.*  
**[Nama Penulis Kedua]:** *Conceptualization, Supervision, Validation, Writing - review & editing.*

## Daftar Pustaka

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

[18] K. Shvachko, H. Kuang, S. Radia, and R. Chansler, "The Hadoop distributed file system," in *Proc. IEEE 26th Symp. Mass Storage Syst. Technol. (MSST)*, Incline Village, NV, USA, May 2010, pp. 1–10, doi: 10.1109/MSST.2010.5496972.

[19] S. Kaufman, S. Rosset, C. Perlich, and O. Stitelman, "Leakage in data mining: Formulation, detection, and avoidance," *ACM Trans. Knowl. Discov. Data (TKDD)*, vol. 6, no. 4, Art. no. 15, pp. 1–21, Dec. 2012, doi: 10.1145/2382577.2382579.

[20] D. Micci-Barreca, "A preprocessing scheme for high-cardinality categorical attributes in classification and prediction problems," *ACM SIGKDD Explor. Newsl.*, vol. 3, no. 1, pp. 27–32, Jul. 2001, doi: 10.1145/507533.507538.

[21] NYC Department of Finance. "NYC Citywide Annualized Calendar Sales Update (w2pb-icbu)." NYC Open Data. Accessed: Dec. 7, 2026. [Online]. Available: https://data.cityofnewyork.us/d/w2pb-icbu

[22] NYC Department of City Planning. "Primary Land Use Tax Lot Output (PLUTO) (64uk-42ks)." NYC Open Data. Accessed: Dec. 7, 2026. [Online]. Available: https://data.cityofnewyork.us/City-Government/PLUTO-Primary-Land-Use-Tax-Lot-Output/64uk-42ks

[23] Apache Software Foundation. "ML Pipelines, Spark Documentation." Apache Spark. Accessed: Dec. 7, 2026. [Online]. Available: https://spark.apache.org/docs/latest/ml-pipeline.html

[24] F. Pedregosa et al., "Scikit-learn: Machine learning in Python," *J. Mach. Learn. Res.*, vol. 12, pp. 2825–2830, Oct. 2011. [Online]. Available: http://www.jmlr.org/papers/v12/pedregosa11a.html

[25] M. Zaharia et al., "Resilient distributed datasets: A fault-tolerant abstraction for in-memory cluster computing," in *Proc. 9th USENIX Symp. Netw. Syst. Des. Implement. (NSDI '12)*, San Jose, CA, USA, Apr. 2012, pp. 15–28. [Online]. Available: https://www.usenix.org/conference/nsdi12/technical-sessions/presentation/zaharia

[26] X. Meng et al., "MLlib: Machine learning in Apache Spark," *J. Mach. Learn. Res.*, vol. 17, no. 34, pp. 1–7, 2016. [Online]. Available: http://www.jmlr.org/papers/v17/15-237.html

[27] J. Bergstra and Y. Bengio, "Random search for hyper-parameter optimization," *J. Mach. Learn. Res.*, vol. 13, pp. 281–305, Feb. 2012. [Online]. Available: https://jmlr.csail.mit.edu/papers/v13/bergstra12a.html
