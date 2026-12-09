# Two-Stage Validation Report

Generated (UTC): 2026-12-07T05:35:11+00:00

Ambang klasifikasi: 2,000,000 USD. Train-core 13,248 baris, validation 2,308 baris.
Kedua model memakai pipeline preprocessing dan parameter regressor yang sama; hanya arsitekturnya yang berbeda.

## Perbandingan keseluruhan (validation)

| model | MAE | RMSE | R2 | MAPE | median AE |
| --- | --- | --- | --- | --- | --- |
| baseline satu tahap | 271,324 | 565,660 | 0.7721 | 0.4312 | 136,986 |
| dua tahap | 268,443 | 566,851 | 0.7711 | 0.4402 | 133,557 |
| selisih (baseline - dua tahap) | 2,881 | -1,191 | -0.0010 | -0.0091 | 3,429 |

Klasifikasi tahap 1: AUC 0.9748, akurasi 0.9649 (proporsi aktual >= 2 juta: 0.0689).

## MAE per segmen harga

| segmen | n | baseline MAE | dua tahap MAE | selisih |
| --- | --- | --- | --- | --- |
| 1_<500k | 204 | 447,312 | 445,730 | +1,582 |
| 2_500k-2M | 1945 | 176,643 | 171,123 | +5,521 |
| 3_2M-5M | 121 | 850,051 | 829,602 | +20,449 |
| 4_>=5M | 38 | 2,329,910 | 2,511,101 | -181,191 |

## Waktu fit (train-core)

| komponen | detik |
| --- | --- |
| classifier | 11.4 |
| low_regressor | 19.7 |
| high_regressor | 14.7 |
| baseline | 27.9 |

## Catatan
- Angka validation dipakai untuk memilih arsitektur, bukan klaim akhir.
- Test tidak dibaca pada mode ini.
