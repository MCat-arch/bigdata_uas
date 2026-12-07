# Ringkasan Terverifikasi Tahap 1–3 (Data Acquisition, Cleaning, Integration & EDA)

## 1. Akuisisi Data (Notebook 01)
- **NYC Property Sales 2025** (NYC Department of Finance via Socrata API `w2pb-icbu`): 84.693 transaksi (1 Jan – 31 Des 2025), 29 kolom, 19,79 MB.
- **PLUTO 26v2** (NYC Department of City Planning `64uk-42ks`): 858.312 bidang tanah (tax lots), 108 kolom (dipilih 26 kolom relevan), 442,16 MB. Keterbatasan temporal: PLUTO 26v2 adalah snapshot lebih baru dari transaksi 2025.

## 2. Pembersihan & Integrasi Data (Notebook 02 & 03)
- Filter kategori hunian residensial 1, 2, dan 3 keluarga (*One/Two/Three Family Dwellings*): menyisakan 38.495 baris (1 Family: 18.316; 2 Family: 15.657; 3 Family: 4.522).
- Pembersihan target `sale_price`: membuang nilai 0/negatif (17.848 baris) dan transaksi non-pasar < $10.000 (1.218 baris), menyisakan **19.429 transaksi valid** (1 Family: 10.022; 2 Family: 7.370; 3 Family: 2.037). Outlier harga rentang log10-IQR ($282.981 – $3.047.905) ditandai sebanyak 1.069 baris pada `price_outlier_flag` tanpa dihapus.
- Validasi kunci BBL (10 digit = borough 1 + block 5 + lot 4): ditemukan 64 perbedaan antara BBL bentukan vs bawaan (62 memakai BBL bentukan, 2 memakai BBL bawaan berdasarkan pencocokan alamat PLUTO).
- **LEFT JOIN (Sales -> PLUTO, many-to-one):** 19.381 baris cocok (**match rate 99,75%**), 48 baris tidak cocok. Imputasi terukur antar-sumber mengisi kekosongan `lotarea` (19.155 baris), `bldgarea` (18.379 baris), dan `yearbuilt` (161 baris) dari data Sales.

## 3. Hasil EDA & Feature Engineering (Notebook 04)
- **Distribusi Target (`sale_price`):** Rata-rata $1.153.128; Median $899.000 (Q1: $690.000, Q3: $1.250.000); Skewness: 11,149; transaksi < $1 juta sebanyak 12.342 (63,52%).
- **Median Harga per Borough:** Manhattan $5.250.000 (n=237), Brooklyn $1.180.000 (n=5.572), Queens $900.000 (n=7.918), Bronx $760.000 (n=2.136), Staten Island $746.875 (n=3.566).
- **Median Harga per Tipe Keluarga:** 1 Family $783.375; 2 Family $990.000; 3 Family $1.270.000.
- **Korelasi Spearman & Multikolinearitas:** `gross_square_feet` (0,548), `numfloors` (0,234), `property_age` (0,127), `lotarea` (0,075). Fitur PLUTO 2026 (`assesstot` r=0,748, `assessland` r=0,575, `unitstotal` r=0,311/VIF=55,18, `unitsres` r=0,299/VIF=53,93) dikeluarkan untuk mencegah kebocoran data masa depan (*temporal leakage*).
- **Rekayasa Fitur & Split Anti-Leakage:**
  - `property_age` = 2025 - `yearbuilt` (45 nilai > 2025 dijadikan NaN; median umur 92 tahun; 39,19% properti berusia >= 100 tahun).
  - `zip_price_index_oof`: rasio median harga ZIP terhadap median borough (skor dasar 100; threshold minimum 30 transaksi/ZIP), dihitung dengan *5-fold GroupKFold* pada train dan referensi train untuk test.
  - `dist_midtown_km` (Times Square: 40.7580, -73.9855) & `dist_wall_street_km` (40.7074, -74.0113) via formula Haversine.
  - Pembagian data menggunakan `GroupShuffleSplit` (80:20, `random_state=42`) berbasis BBL agar properti yang sama tidak bocor antar-split: **15.556 train** dan **3.873 test** (total 11 kolom).
