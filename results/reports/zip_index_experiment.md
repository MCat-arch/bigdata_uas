# Eksperimen ZIP Price Index

Generated (UTC): 2026-12-07T03:39:25+00:00

Pertanyaan: apakah `zip_price_index_oof` meningkatkan akurasi prediksi?
Hanya satu fitur yang berbeda; parameter final, seed, split, dan preprocessing lain identik.

## Hasil

| model | fitur | val MAE | val RMSE | val R2 | test MAE | test RMSE | test R2 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| A_tanpa_zip | 8 | 248,388 | 447,412 | 0.8574 | 313,249 | 1,000,355 | 0.5634 |
| B_dengan_zip | 9 | 230,140 | 422,056 | 0.8731 | 294,289 | 981,300 | 0.5799 |

Delta MAE (A - B), validation: 18,248 USD (+7.35%)
Delta MAE (A - B), test: 18,960 USD (+6.05%)

Positif = model B (dengan ZIP index) memiliki MAE lebih kecil.

## Audit leakage zip_price_index_oof

| split | n | p05 | median | p95 | Spearman vs sale_price |
| --- | --- | --- | --- | --- | --- |
| train | 15,556 | 68.07 | 100.00 | 156.78 | 0.4844 |
| test | 3,873 | 67.80 | 100.00 | 157.89 | 0.5000 |

- Spearman index vs dist_midtown_km: -0.303
- Spearman index vs dist_wall_street_km: -0.189
- Nilai unik index: 499

Interpretasi: distribusi index train dan test hampir identik dan korelasinya dengan jarak konsisten, sesuai definisi 'skor lokasi relatif'. Menurut feature dictionary, skor train dibuat out-of-fold dan skor test memakai referensi train. Namun tanpa ZIP/tanggal mentah, klaim bebas leakage tidak dapat dibuktikan secara numerik - hanya didukung dokumentasi.

## Catatan metodologis
- Perbandingan utama memakai validation untuk menghindari pemilihan fitur di test.
- Test dievaluasi sekali untuk kedua model dengan protokol yang sama.
