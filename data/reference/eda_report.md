# Laporan EDA dan Feature Engineering

## Tujuan

Analisis ini memeriksa pola harga jual properti, perbedaan karakteristik
antarwilayah dan tipe properti, hubungan fitur dengan harga, kualitas data,
serta fitur yang disiapkan untuk pemodelan.

## Distribusi harga jual

| ukuran | nilai |
| --- | --- |
| Transaksi valid | 19,429 |
| Rata-rata | $1,153,128 |
| Median | $899,000 |
| Q1 | $690,000 |
| Q3 | $1,250,000 |
| Minimum | $10,000 |
| Maksimum | $46,000,000 |
| Skewness | 11.149 |

Sebanyak **12,342 transaksi (63.52%)** memiliki harga
di bawah $1 juta. Skewness sebesar **11.149** menunjukkan distribusi
harga menceng ke kanan: ada sejumlah kecil transaksi dengan harga jauh lebih tinggi
daripada kebanyakan transaksi.

### Jumlah transaksi per kelompok harga

| sale_price | jumlah_transaksi | persentase |
| --- | --- | --- |
| < $500 ribu | 1726 | 8.88% |
| $500 ribu–< $1 juta | 10616 | 54.64% |
| $1–< $1,5 juta | 3908 | 20.11% |
| $1,5–< $2 juta | 1677 | 8.63% |
| $2–< $3 juta | 856 | 4.41% |
| $3–< $5 juta | 377 | 1.94% |
| $5–< $10 juta | 205 | 1.06% |
| $10 juta atau lebih | 64 | 0.33% |

### Outlier

Terdapat **1,069** transaksi yang ditandai sebagai outlier.
Mengikuti kolom `price_outlier_flag` pada dataset gabungan.

Outlier adalah nilai yang jauh dari rentang mayoritas menurut aturan yang dipakai.
Penanda outlier tidak otomatis berarti data salah; nilai tersebut perlu ditinjau
sebelum diputuskan untuk dihapus atau dipertahankan.

## Perbandingan harga menurut borough

| borough_name | jumlah_transaksi | median_harga | rata_rata | Q1 | Q3 |
| --- | --- | --- | --- | --- | --- |
| Manhattan | 237 | $5,250,000 | $6,789,391 | $2,500,000 | $8,750,000 |
| Brooklyn | 5572 | $1,180,000 | $1,513,937 | $815,000 | $1,768,772 |
| Queens | 7918 | $900,000 | $983,013 | $705,000 | $1,200,000 |
| Bronx | 2136 | $760,000 | $806,913 | $611,738 | $950,000 |
| Staten Island | 3566 | $746,875 | $799,861 | $610,000 | $917,375 |

Median dipakai sebagai pembanding utama karena lebih tahan terhadap pengaruh
sejumlah transaksi yang sangat mahal. Boxplot membantu melihat median, rentang
antar-kuartil, dan sebaran harga di masing-masing borough.

## Perbandingan harga menurut kategori family

| family_type | jumlah_transaksi | median_harga | rata_rata | Q1 | Q3 |
| --- | --- | --- | --- | --- | --- |
| 1 Family | 10022 | $783,375 | $1,036,197 | $635,000 | $999,000 |
| 2 Family | 7370 | $990,000 | $1,207,972 | $780,000 | $1,349,795 |
| 3 Family | 2037 | $1,270,000 | $1,529,990 | $950,000 | $1,710,000 |

Kategori 1 Family, 2 Family, dan 3 Family adalah kategori tipe hunian dalam data,
bukan jumlah penghuni atau jumlah bangunan pada satu properti.

## Luas, tahun pembangunan, dan jumlah lantai

Grafik scatter plot pada notebook membandingkan harga dengan luas tanah,
`gross_square_feet`, tahun pembangunan, dan jumlah lantai.

Secara visual, hubungan harga dengan `gross_square_feet` terlihat lebih jelas
positif dibandingkan hubungan dengan luas tanah. Hubungan dengan tahun pembangunan
cenderung sedikit negatif, sedangkan jumlah lantai cenderung positif. Scatter plot
menunjukkan pola, bukan bukti bahwa satu fitur menyebabkan perubahan harga.

## Korelasi dan pemeriksaan fitur

Korelasi Spearman mengukur arah dan kekuatan hubungan berperingkat. Nilai positif
menunjukkan kecenderungan harga meningkat bersama fitur; nilai negatif menunjukkan
kecenderungan berlawanan. Korelasi bukan bukti sebab-akibat.

### Korelasi fitur numerik dengan harga

| fitur | jumlah_data | spearman |
| --- | --- | --- |
| assessland | 19381 | 0.575 |
| assesstot | 19381 | 0.748 |
| bldgarea | 19319 | 0.547 |
| gross_square_feet | 19319 | 0.548 |
| lotarea | 19353 | 0.075 |
| numfloors | 19223 | 0.234 |
| property_age | 19373 | 0.127 |
| residential_units | 19353 | 0.315 |
| total_units | 19353 | 0.328 |
| unitsres | 19347 | 0.299 |
| unitstotal | 19347 | 0.311 |
| yearbuilt | 19373 | -0.127 |

`unitsres` dan `unitstotal` menunjukkan korelasi positif dengan harga pada analisis
sebelumnya, masing-masing sekitar 0,299 dan 0,311. Namun, keduanya sangat berkorelasi
satu sama lain (sekitar 0,98) dan berasal dari snapshot PLUTO 2026, sehingga hanya
dibahas di EDA dan tidak dimasukkan ke fitur model untuk transaksi 2025.

`assesstot` dan `assessland` juga menunjukkan korelasi tinggi pada pemeriksaan awal,
tetapi tidak digunakan sebagai fitur model karena berasal dari data penilaian PLUTO
yang lebih baru daripada periode transaksi yang diprediksi.

## Umur properti

Umur properti dibuat dengan tahun valuasi 2025 dikurangi tahun pembangunan.
Tahun bangun setelah 2025 diperlakukan sebagai nilai tidak valid dan tidak digunakan.

| ukuran | nilai |
| --- | --- |
| Jumlah umur properti valid | 19,373 |
| Median umur | 92.0 tahun |
| Rata-rata umur | 83.5 tahun |
| Nilai kosong | 56 |
| Umur 100 tahun atau lebih | 7,592 (39.19%) |

## Fitur lokasi

`zip_price_index_oof` membandingkan median harga ZIP dengan median borough.
Skor 100 berarti setara dengan median borough; skor di atas 100 berarti median
ZIP relatif lebih tinggi. Skor train dibuat secara out-of-fold, dan skor test
menggunakan data train agar harga test tidak dipakai untuk membentuk skor.

`dist_midtown_km` dan `dist_wall_street_km` adalah jarak lurus dari koordinat
properti ke titik acuan di Manhattan, bukan jarak perjalanan melalui jalan.

## Nilai kosong dan pembagian data

Nilai kosong pada fitur properti dipertahankan di CSV model. Imputasi median dan
modus serta one-hot encoding dilakukan setelah pembagian train/test, dengan
parameter yang dipelajari dari data train saja.

| kolom | jumlah_kosong |
| --- | --- |
| gross_square_feet | 110 |
| numfloors | 206 |
| property_age | 56 |
| lotarea | 76 |
| zip_price_index_oof | 0 |
| dist_midtown_km | 0 |
| dist_wall_street_km | 0 |
| borough_name | 0 |
| family_type | 0 |
| sale_price | 0 |
| data_split | 0 |

### Pembagian train/test

| bagian_data | jumlah |
| --- | --- |
| train | 15556 |
| test | 3873 |

## Fitur yang disiapkan untuk model

Fitur numerik: `gross_square_feet`, `numfloors`, `property_age`, `lotarea`,
`zip_price_index_oof`, `dist_midtown_km`, dan `dist_wall_street_km`.

Fitur kategorikal: `borough_name` dan `family_type`.

` sale_price ` adalah target prediksi. `data_split` hanya penanda pembagian data,
bukan fitur input model.

## File model-ready

CSV model-ready berisi **19,429 baris** dan **11 kolom**.
File ini disimpan sebagai `nyc_housing_model_ready.csv` di folder output Notebook 04.

## Catatan interpretasi

Grafik dan korelasi digunakan untuk memahami pola dan membantu pemilihan fitur.
Hasil EDA tidak membuktikan hubungan sebab-akibat. Fitur yang berasal dari data
setelah tanggal transaksi perlu dihindari agar model tidak menggunakan informasi
masa depan.
