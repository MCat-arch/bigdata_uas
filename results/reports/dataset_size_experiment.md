# Eksperimen Ukuran Dataset dan Runtime

Generated (UTC): 2026-12-07T03:51:41+00:00

Parameter model dibekukan pada konfigurasi final; hanya ukuran training yang berubah.
3 ulangan per ukuran, subset bertingkat per borough, seed deterministik.

## Resource
- CPU logical: 4, RAM 7.6 GB
- Spark: 3.5.3, default parallelism 4, shuffle partitions 8
- num_workers XGBoost: 4

## Ringkasan (mean +/- std)

| fraction | train rows | preprocessing (s) | training (s) | total (s) | test MAE | test RMSE | test R2 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 25% | 3,890 | 4.80 +/- 3.19 | 17.03 +/- 5.09 | 21.82 | 311,759 | 1,061,997 | 0.5075 |
| 50% | 7,779 | 2.55 +/- 0.39 | 14.74 +/- 0.18 | 17.29 | 302,066 | 1,012,618 | 0.5514 |
| 75% | 11,666 | 1.92 +/- 0.11 | 15.11 +/- 0.71 | 17.03 | 297,751 | 997,615 | 0.5652 |
| 100% | 15,556 | 1.63 +/- 0.37 | 15.52 +/- 0.34 | 17.15 | 296,450 | 996,822 | 0.5665 |

## Catatan
- Spark startup tidak dihitung sebagai bagian dari runtime per run; diukur terpisah (seluruh run berada dalam satu SparkSession).
- Local mode pada satu device bukan bukti skalabilitas cluster multi-node.
- Evaluasi memakai test set tetap karena subset 100% sama dengan seluruh train (validation akan in-sample). Parameter sudah dibekukan sebelum eksperimen; hasil ini tidak dipakai untuk memilih model.
