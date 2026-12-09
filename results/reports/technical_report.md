# Laporan Teknis — NYC Property Valuation dengan Spark & XGBoost

Tanggal eksekusi: 7 Desember 2026
Lingkungan pelatihan awal: WSL2 Ubuntu 24.04, Python 3.12.3, OpenJDK 17.0.21, PySpark 3.5.3,
XGBoost 2.1.4, Spark local[*] (4 vCPU, RAM 7,6 GB untuk VM WSL).
Catatan: local mode satu device, bukan cluster multi-node.

## Catatan verifikasi Docker (8 Desember 2026)

Pipeline Big Data, EDA, dan baseline MLlib dijalankan dalam Docker Compose
(Ubuntu 24.04, Hadoop 3.4.1, Spark 3.5.3; service 4 CPU / 6 GB). ETL selesai
dalam 1.596,22 detik; `sales_clean`, `pluto_clean`, dan `merged` identik dengan
referensi. HDFS bertahan setelah container dibuat ulang. Model XGBoost baseline
dan dua tahap yang sudah ada berhasil dimuat ulang di Docker; MAE baseline
294.690,60 pada 3.873 test rows cocok dengan artefak evaluasi. Model final
XGBoost tidak dilatih ulang di Docker; hasil dan waktu training di bawah tetap
berasal dari eksperimen awal WSL. Docker Desktop pada Windows memakai backend
WSL2, dan tidak ada benchmark A/B terkontrol atas overhead Docker.

## 1. Tujuan

Mengestimasi `sale_price` (USD) properti NYC dari 9 fitur (8 numerik + 1
kategorikal) memakai `xgboost.spark.SparkXGBRegressor`, dengan protokol yang
mencegah kebocoran test set.

## 2. Data

- 19.429 baris, 11 kolom; 15.556 train / 3.873 test.
- Fitur: tujuh numerik properti/lokasi + `family_type` ordinal (1/2/3) +
  `borough_name` one-hot.
- Missing: 110 `gross_square_feet`, 206 `numfloors`, 56 `property_age`,
  76 `lotarea`; diimputasi median dari training.
- `sale_price` minimum 10.000, median 898.000, maksimum 46.000.000 USD;
  skewness tinggi (ekor kanan panjang, 64 transaksi >= 10 juta).

## 3. Metode

Pipeline Spark ML: Imputer median -> StringIndexer -> OneHotEncoder ->
VectorAssembler, di-fit hanya pada data training yang relevan. Tuning pada
train-core (13.248) dan validation (2.308); parameter dibekukan lalu model
final di-fit pada 15.556 baris train dan dievaluasi sekali pada test.

## 4. Hasil screening kandidat (validation)

| kandidat | val MAE | val RMSE | val R² | fit time |
| --- | --- | --- | --- | --- |
| A Wuxi-inspired | 284.198 | 583.012 | 0.7579 | 19,1 s |
| B moderate | 284.109 | 593.180 | 0.7494 | 9,9 s |
| C Lisbon-inspired | 277.429 | 572.932 | 0.7662 | 29,9 s |

C terbaik, tetapi tuning random search mengalahkannya.

## 5. Random search (15 trial, objective validation MAE)

Trial terbaik (#13): `n_estimators=363`, `max_depth=9`,
`learning_rate=0.0151`, `min_child_weight=11`, `subsample=0.798`,
`colsample_bytree=0.532`, `gamma=0.191`, `reg_alpha=2.988`,
`reg_lambda=2.881`; validation MAE 271.324.

Rentang hasil trial: MAE validation 271.324–298.579. Kedalaman 9 dengan
learning rate rendah dan regularisasi kuat konsisten dengan pola Lisbon,
meskipun jumlah tree jauh lebih kecil agar hemat runtime. Ini hasil pemilihan
pada validation dataset ini, bukan optimum universal.

## 6. Evaluasi final (test, sekali)

| metrik | test | train |
| --- | --- | --- |
| MAE | 294.691 USD | 236.272 USD |
| RMSE | 984.221 USD | 504.314 USD |
| R² | 0,5774 | 0,8184 |
| MAPE | 37,8% | 44,2% |

Preprocessing 9,9 s; training 27,4 s.

Tingginya RMSE dan turunnya R² di test dibanding validation (R² 0,873 pada
validation untuk model B) disebabkan beberapa transaksi ekstrem di test,
termasuk satu transaksi 46 juta USD. MAE lebih stabil sebagai ukuran error
tipikal.

### Error per borough (test)

| borough | n | MAE | RMSE |
| --- | --- | --- | --- |
| Manhattan | 46 | 3.780.009 | 7.555.929 |
| Brooklyn | 1.120 | 432.200 | 857.782 |
| Queens | 1.614 | 200.254 | 389.502 |
| Bronx | 410 | 170.040 | 254.343 |
| Staten Island | 683 | 132.453 | 209.712 |

Manhattan hanya 237 baris di seluruh dataset (46 di test), harga median 5,25
juta, dan variasi ekstrem; model tidak cukup data untuk borough ini. Ini
keterbatasan data, bukan alasan menghapus outlier.

## 6A. Model dua tahap (perbaikan error)

Model dua tahap dibangun untuk memperbaiki dua kelemahan baseline: bias pada
rumah murah dan pemampatan harga mahal. Tahap 1 adalah `SparkXGBClassifier`
(300 tree, depth 6) yang memprediksi probabilitas harga >= 2 juta USD; tahap 2
adalah dua `SparkXGBRegressor` dengan parameter yang sama seperti baseline,
dilatih terpisah pada segmen < 2 juta (14.360 baris) dan >= 2 juta (1.196
baris). Prediksi akhir memakai nilai harapan
`p(high) * pred_high + (1-p) * pred_low`.

Pemilihan arsitektur hanya memakai validation (2.308 baris):

| model | MAE | RMSE | R2 | MAPE | median AE |
| --- | --- | --- | --- | --- | --- |
| baseline satu tahap | 271.324 | 565.660 | 0,7721 | 43,12% | 136.986 |
| dua tahap | **268.443** | 566.851 | 0,7711 | 44,02% | **133.557** |

Klasifikasi tahap 1 pada validation: AUC 0,9748; akurasi 0,9649 (proporsi
aktual >= 2 juta 6,89%). MAE turun 2.881 USD (1,06%) dan median error turun
3.429 USD, walau RMSE dan R2 praktis tidak berubah.

Evaluasi final pada test (3.873 baris, sekali setelah konfigurasi dibekukan):

| metrik | baseline | dua tahap | selisih |
| --- | --- | --- | --- |
| MAE | 294.691 | **286.455** | +8.235 (+2,79%) |
| RMSE | 984.221 | **917.717** | +66.505 |
| R2 | 0,5774 | **0,6326** | +0,0552 |
| MAPE | 37,78% | **37,16%** | -0,62 poin |
| median AE | 133.237 | **130.801** | +2.436 |

Klasifikasi tahap 1 pada test: AUC 0,9662; akurasi 0,9551.

MAE per segmen harga (test):

| segmen | n | baseline MAE | dua tahap MAE | selisih |
| --- | --- | --- | --- | --- |
| < 500k | 321 | 398.379 | 396.148 | +2.231 |
| 500k-2 juta | 3.246 | 171.200 | 166.765 | +4.435 |
| 2-5 juta | 251 | 865.685 | 845.635 | +20.050 |
| >= 5 juta | 55 | 4.371.888 | 4.158.277 | +213.610 |

Perbaikan terjadi di semua segmen, termasuk Manhattan (MAE 3.780.009 ->
3.533.278 USD) dan rumah di bawah 500k, tetapi bias rumah murah belum hilang:
MAE segmen < 500k masih 396k USD. Ini sesuai perkiraan bahwa dua tahap adalah
perbaikan kecil tanpa fitur baru, bukan lompatan kualitas.

Waktu: preprocessing 9,6 s; classifier 23,1 s; regressor low 18,9 s; regressor
high 12,6 s. Keempat artefak dimuat ulang dari disk dan memprediksi 5 baris test
(`reload_check` di `data/output/metrics/two_stage_test_metrics.json`).
Perbandingan lengkap: `results/reports/model_comparison.md` dan grafik
`results/figures/two_stage_vs_baseline.png`.

## 7. Eksperimen ZIP price index

| model | fitur | val MAE | test MAE | val R² |
| --- | --- | --- | --- | --- |
| A tanpa ZIP | 8 | 248.388 | 313.249 | 0,8574 |
| B dengan ZIP | 9 | 230.140 | 294.289 | 0,8731 |

Delta MAE (A−B) = 18.248 USD pada validation (7,35% lebih baik) dan 18.960 USD
pada test (6,05%). Fitur lokasi relatif ini membantu, dengan catatan audit
leakage terbatas pada dokumentasi karena CSV tidak memuat ZIP/tanggal mentah.

## 8. Eksperimen ukuran dataset dan runtime

| fraction | baris | preprocessing (s) | training (s) | test MAE | test R² |
| --- | --- | --- | --- | --- | --- |
| 25% | 3.890 | 4,80 ± 3,19 | 17,03 ± 5,09 | 311.759 | 0,5075 |
| 50% | 7.779 | 2,55 ± 0,39 | 14,74 ± 0,18 | 302.066 | 0,5514 |
| 75% | 11.666 | 1,92 ± 0,11 | 15,11 ± 0,71 | 297.751 | 0,5652 |
| 100% | 15.556 | 1,63 ± 0,37 | 15,52 ± 0,34 | 296.450 | 0,5665 |

Akurasi membaik seiring data, dengan keuntungan besar sampai 75%. Runtime
training hampir datar (14–17 s) karena pada 15 ribu baris dan 4 core, biaya
dominannya overhead job Spark dan 363 tree, bukan volume data. Kesimpulan ini
berlaku untuk local mode; bukan bukti skalabilitas cluster.

## 9. Keterbatasan

1. Tidak ada ZIP/BBL/tanggal pada CSV, sehingga skema OOF
   `zip_price_index_oof` tidak dapat diverifikasi ulang; hanya dokumentasi
   dan statistik yang mendukung.
2. Manhattan sangat sedikit (237 baris) sehingga error tinggi dan metrik
   borough tidak sebanding.
3. Test ekstrem (46 juta USD) mendominasi RMSE/R²; median error lebih
   informatif.
4. Local mode 4 core; hasil runtime tidak mewakili cluster.
5. Duplikasi 3 baris dipertahankan (tidak melintasi split).
6. Model dua tahap hanya menurunkan MAE 2,79%; segmen < 500k dan >= 5 juta
   tetap sulit karena fitur yang tersedia tidak membedakan kualitas/luxury.
   Perbaikan kelas model memerlukan fitur eksternal (building class, year built,
   ZIP/koordinat), bukan arsitektur baru.

## 10. Reproduksi

Lihat `docs/experiment_protocol.md` dan `README.md`. Seluruh metrik berasal
dari file di `data/output/`, `results/reports/`, dan `results/logs/`.
