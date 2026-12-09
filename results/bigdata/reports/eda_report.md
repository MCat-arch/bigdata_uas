# EDA — Dataset Hasil ETL Big Data

Sumber: `hdfs://localhost:9000/nyc-property/processed/sales_pluto_merged` (Parquet HDFS), **19,429 baris**, 62 kolom.
Agregasi Spark; Spearman/VIF/eta-squared dihitung dari subset kolom yang dikumpulkan ke Pandas (19.429 baris).

## 1. Statistik deskriptif

|                   |     n |             mean |              std |   min |     q1 |   median |           q3 |             max |
|:------------------|------:|-----------------:|-----------------:|------:|-------:|---------:|-------------:|----------------:|
| sale_price        | 19429 |      1.15313e+06 |      1.25627e+06 | 10000 | 690000 |   899000 |     1.25e+06 |     4.6e+07     |
| gross_square_feet | 19319 |   1996.9         |    955.03        |   136 |   1344 |     1800 |  2400        | 43504           |
| lotarea           | 19353 |   3097.53        |   2179.39        |   297 |   2000 |     2500 |  4000        | 88945           |
| yearbuilt         | 19418 |   1941.71        |     31.86        |  1800 |   1920 |     1935 |  1960        |  2026           |
| numfloors         | 19223 |      2.13        |      0.56        |     1 |      2 |        2 |     2.5      |     9           |
| unitsres          | 19347 |      2.18        |     15.53        |     0 |      1 |        1 |     2        |   539           |
| unitstotal        | 19347 |      2.22        |     15.64        |     0 |      1 |        2 |     2        |   539           |
| assesstot         | 19381 | 122497           | 991739           |  2460 |  45180 |    56820 | 77340        |     2.30305e+07 |
| assessland        | 19381 |  31226.6         | 299105           |   360 |   9900 |    12840 | 17340        |     6.9633e+06  |

## 2. Missing values (teratas, %)

|                   |   missing_pct |
|:------------------|--------------:|
| apartment_number  |        100    |
| ease_ment         |        100    |
| ownertype         |         99.91 |
| resarea           |         92.96 |
| yearalter1        |          9.51 |
| yearalter2        |          1.43 |
| bin               |          1.37 |
| longitude         |          1.15 |
| council_district  |          1.15 |
| nta               |          1.15 |
| census_tract_2020 |          1.15 |
| community_board   |          1.15 |

## 3. Distribusi harga

- Skewness: **11.149**.
- Rentang log-IQR: 282,981 – 3,047,905 USD; 1,069 transaksi ditandai.
- IQR linear (pembanding): -150,000 – 2,090,000 USD; 1,430 ditandai.

| price_band   |   count |
|:-------------|--------:|
| <500k        |    1726 |
| 500k-1jt     |   10616 |
| 1-2jt        |    5585 |
| 2-3jt        |     856 |
| 3-5jt        |     377 |
| 5-7.5jt      |     153 |
| 7.5-10jt     |      52 |
| >=10jt       |      64 |

## 4. Harga per borough

| borough_name   |    n |        median |             mean |           q1 |               q3 |   share_pct |
|:---------------|-----:|--------------:|-----------------:|-------------:|-----------------:|------------:|
| Manhattan      |  237 |      5.25e+06 |      6.78939e+06 |      2.5e+06 |      8.75e+06    |        1.22 |
| Brooklyn       | 5572 |      1.18e+06 |      1.51394e+06 | 815000       |      1.76877e+06 |       28.68 |
| Queens         | 7918 | 900000        | 983013           | 705000       |      1.2e+06     |       40.75 |
| Bronx          | 2136 | 760000        | 806913           | 611738       | 950000           |       10.99 |
| Staten Island  | 3566 | 746875        | 799861           | 610000       | 917375           |       18.35 |

## 5. Harga per family type

| family_type   |     n |        median |        mean |     q1 |              q3 |   share_pct |
|:--------------|------:|--------------:|------------:|-------:|----------------:|------------:|
| 3 Family      |  2037 |      1.27e+06 | 1.52999e+06 | 950000 |      1.71e+06   |       10.48 |
| 2 Family      |  7370 | 990000        | 1.20797e+06 | 780000 |      1.3498e+06 |       37.93 |
| 1 Family      | 10022 | 783375        | 1.0362e+06  | 635000 | 999000          |       51.58 |

## 6. Screening fitur

Spearman terhadap `sale_price`:

|                   |   spearman |
|:------------------|-----------:|
| assesstot         |     0.7476 |
| assessland        |     0.5751 |
| gross_square_feet |     0.5475 |
| unitstotal        |     0.3111 |
| unitsres          |     0.2985 |
| numfloors         |     0.2339 |
| lotarea           |     0.075  |
| yearbuilt         |    -0.1275 |

Eta-squared terhadap log10(harga), kategori <30 transaksi digabung:

|              |   eta_squared |
|:-------------|--------------:|
| nta          |        0.3781 |
| zonedist1    |        0.2139 |
| borough_code |        0.1786 |
| bldgclass    |        0.1724 |
| family_type  |        0.0523 |

## 7. Multikolinearitas (VIF)

| feature           |    vif |   n_complete |
|:------------------|-------:|-------------:|
| lotarea           |  1.133 |        19131 |
| gross_square_feet |  1.578 |        19131 |
| yearbuilt         |  1.029 |        19131 |
| numfloors         |  1.429 |        19131 |
| unitsres          | 55.97  |        19131 |
| unitstotal        | 57.208 |        19131 |

## 8. Outlier

- `price_outlier_flag` menyala pada 1,069 baris (metode log10-IQR, tidak dihapus).

## 9. Hubungan fisik dan umur

- `property_age`: median 92.0 tahun, rata-rata 83.5 tahun.
- Bangunan berusia >=100 tahun: 7,592 (39.08%).
- Scatter tercakup pada `figures/feature_relationships.png`.

## 10. Catatan metode

- Tanpa hubungan sebab-akibat; seluruh angka deskriptif.
- Harga ekstrem tidak dihapus; hanya ditandai.
- `assesstot`/`assessland`/`unitsres`/`unitstotal` dibahas untuk EDA, tidak dipakai sebagai fitur model (snapshot 2026).
- Waktu eksekusi EDA: 29.37 detik.