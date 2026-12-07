# Input Validation Report

Generated (UTC): 2026-12-07T03:20:16+00:00
Status: **PASS**

## File
- Path: `/mnt/d/nyc-property-xgboost/data/input/nyc_housing_model_ready.csv`
- Size: 2,096,580 bytes
- SHA256: `f50d7273408fe874011988c69b68251a872737ba2dfacd714ef63bca3c80b2cb`
- Shape: 19,429 baris x 11 kolom

## Schema aktual

| kolom | tipe |
| --- | --- |
| gross_square_feet | double |
| numfloors | double |
| property_age | double |
| lotarea | double |
| zip_price_index_oof | double |
| dist_midtown_km | double |
| dist_wall_street_km | double |
| borough_name | string |
| family_type | string |
| sale_price | bigint |
| data_split | string |

## Missing values

| kolom | kosong |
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

## Split

| split | baris |
| --- | --- |
| test | 3,873 |
| train | 15,556 |

## family_type

| nilai mentah | jumlah | mapping ordinal |
| --- | --- | --- |
| 3 Family | 2,037 | 3 |
| 1 Family | 10,022 | 1 |
| 2 Family | 7,370 | 2 |

Duplikasi baris penuh: 3 (grup per split: {'test': 2, 'train': 4})

## Target sale_price (USD)

min 10,000 | max 46,000,000 | mean 1,153,128 | null 0.0 | non-positif 0.0

## Statistik deskriptif

| fitur | n | mean | std | min | q25 | median | q75 | max |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| gross_square_feet | 19319 | 1996.8951 | 955.025 | 136.00 | 1344.00 | 1800.00 | 2400.00 | 43504.00 |
| numfloors | 19223 | 2.1253 | 0.5626 | 1.00 | 2.00 | 2.00 | 2.50 | 9.00 |
| property_age | 19373 | 83.4853 | 31.6396 | 0.00 | 65.00 | 92.00 | 105.00 | 225.00 |
| lotarea | 19353 | 3097.5252 | 2179.3926 | 297.00 | 2000.00 | 2500.00 | 3990.00 | 88945.00 |
| zip_price_index_oof | 19429 | 104.9652 | 32.7731 | 55.46 | 84.44 | 100.00 | 115.83 | 491.53 |
| dist_midtown_km | 19429 | 16.535 | 5.6896 | 0.58 | 12.93 | 16.29 | 19.83 | 36.16 |
| dist_wall_street_km | 19429 | 15.6078 | 5.7128 | 1.62 | 11.19 | 15.29 | 20.36 | 30.44 |
| sale_price | 19429 | 1153127.5452 | 1256267.2751 | 10000.00 | 689000.00 | 898000.00 | 1250000.00 | 46000000.00 |

## Borough

| borough | baris |
| --- | --- |
| Brooklyn | 5,572 |
| Staten Island | 3,566 |
| Manhattan | 237 |
| Queens | 7,918 |
| Bronx | 2,136 |

## Nilai ekstrem (dipertahankan, hanya dilaporkan)

- property_age: {'non_positive': 75}
- property_age_over_300: 0
- gross_sqft_over_10000: 9
- lotarea_over_100000: 0

## Identifier
- Kolom mirip identifier: ['zip_price_index_oof']
- Tidak ada kolom ZIP mentah/BBL/tanggal transaksi; zip_price_index_oof hanya tersedia sebagai skor yang sudah dihitung. Skema OOF tidak dapat dihitung ulang dari file ini.

## Temuan
- Tidak ada masalah yang menggagalkan validasi.
- PERINGATAN: 3 baris duplikat penuh; semua berada di dalam split yang sama
- PERINGATAN: terdapat nilai non-positif pada fitur luas/lantai; dipertahankan, hanya dilaporkan
