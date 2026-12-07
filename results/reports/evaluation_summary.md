# Evaluation Summary (test set)

Rows: 3,873

| metrik | nilai |
| --- | --- |
| MAE | 294,690.60 |
| RMSE | 984,221.42 |
| R2 | 0.58 |
| MAPE | 0.38 |

## Metrik per borough (test)

| borough | n | MAE | RMSE |
| --- | --- | --- | --- |
| Manhattan | 46 | 3,780,009 | 7,555,929 |
| Brooklyn | 1120 | 432,200 | 857,782 |
| Queens | 1614 | 200,254 | 389,502 |
| Bronx | 410 | 170,040 | 254,343 |
| Staten Island | 683 | 132,453 | 209,712 |

## Reload check
Model dan pipeline berhasil dimuat ulang dari disk dan memprediksi 5 baris test. Contoh: actual 999,999 -> pred 1,058,571; actual 905,000 -> pred 805,242; actual 955,000 -> pred 744,474

## Catatan
- RMSE dan R2 pada test sangat dipengaruhi beberapa transaksi ekstrem (harga maksimum test 46 juta USD); MAE lebih stabil sebagai ukuran tipikal.
- Test hanya dievaluasi sekali setelah parameter dibekukan.
- Model dua tahap (classifier >= 2 juta + regressor per segmen) menurunkan MAE
  test menjadi 286.455 USD (R2 0,6326). Lihat `two_stage_evaluation.md` dan
  `model_comparison.md`; baseline di atas tetap dipertahankan sebagai pembanding.
