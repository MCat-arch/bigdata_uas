# Protokol Eksperimen

Dokumen ini membekukan protokol yang benar-benar dijalankan. Semua angka
berasal dari eksekusi aktual pada 7 Desember 2026, Spark 3.5.3 local[*]
(4 vCPU, RAM 7,6 GB di WSL2 Ubuntu 24.04), xgboost 2.1.4.

## 1. Pembagian data

| tahap | data | baris |
| --- | --- | --- |
| Tuning (screening + random search) | train-core | 13.248 |
| Tuning (evaluasi kandidat) | validation | 2.308 |
| Final fit | seluruh train | 15.556 |
| Evaluasi final | test (sekali) | 3.873 |

- Split test memakai `data_split` dari dataset; tidak diubah.
- Validation = 15% acak dari train dengan seed 42 (`randomSplit([0.85, 0.15], seed=42)`).
- Test tidak pernah dipakai untuk tuning, imputasi, encoding, atau pemilihan model.

## 2. Preprocessing

Pipeline Spark ML: `Imputer(median)` -> `StringIndexer(handleInvalid=keep)` ->
`OneHotEncoder` -> `VectorAssembler`. Fit hanya pada data train yang relevan,
transform diterapkan ke validation/test. `family_type` tetap numerik 1/2/3.

## 3. Kandidat dan tuning

- Tiga kandidat (A Wuxi-inspired, B moderate, C Lisbon-inspired) dijalankan
  dengan parameter dari plan bagian 5.4.
- Pemilihan kandidat berdasarkan validation MAE terkecil.
- Random search 15 trial, seed 42, ruang pencarian plan bagian 5.5,
  objective validation MAE. Tidak ada early stopping; test tidak disentuh.
- Parameter final = trial dengan validation MAE terkecil, lalu refit pada
  seluruh train dengan preprocessing yang juga di-fit ulang pada seluruh train.

## 4. Evaluasi

MAE, RMSE, R², MAPE pada test, ditambah metrik train untuk melihat gap dan
metrik per borough. RMSE/R² test sangat dipengaruhi transaksi ekstrem
(maksimum 46 juta USD); MAE dilaporkan sebagai ukuran tipikal.

## 5. Eksperimen

### 5.1 ZIP price index
Model A (tanpa `zip_price_index_oof`) vs B (dengan), parameter dan seed
identik. Perbandingan utama pada validation; test hanya sebagai konfirmasi
karena kedua model dievaluasi sekali dengan protokol yang sama.

### 5.2 Ukuran dataset dan runtime
Subset 25/50/75/100% dari train, diambil bertingkat per borough dengan seed
deterministik (42 + ulangan). 3 ulangan per ukuran. Preprocessing di-fit ulang
pada setiap subset. Runtime preprocessing = fit + transform + materialisasi
(`count`), runtime training = waktu `fit` estimator. Evaluasi memakai test set
tetap karena subset 100% mencakup seluruh train sehingga validation akan
in-sample; parameter sudah dibekukan sebelumnya dan hasil ini tidak dipakai
untuk memilih model.

### 5.3 Model dua tahap
Tahap 1: `SparkXGBClassifier` (300 tree, depth 6, lr 0,03) memprediksi
probabilitas `sale_price >= 2.000.000`; ambang dibekukan dari analisis CV
sebelumnya. Tahap 2: dua `SparkXGBRegressor` dengan parameter final yang sama,
dilatih pada segmen < 2 juta dan >= 2 juta. Prediksi akhir adalah nilai
harapan `p*high + (1-p)*low`. Perbandingan arsitektur memakai train-core dan
validation dengan pipeline yang sama; setelah itu model di-fit pada seluruh
train dan dievaluasi sekali pada test. Parameter classifier dan regressor
tidak diubah setelah validation.

## 6. Reproduksi

```
python src/smoke_test.py
python src/validate_input.py
python src/preprocessing.py
python src/train_xgboost.py --mode candidate-screening
python src/train_xgboost.py --mode tune
python src/train_xgboost.py --mode final
python src/two_stage.py --mode validation
python src/two_stage.py --mode final
python src/two_stage.py --mode reload-check
python src/compare_models.py
python src/run_zip_experiment.py
python src/run_size_experiment.py
python src/evaluate.py --mode reports
```

Seed, parameter, dan konfigurasi Spark tersimpan di `results/reports/` dan
`results/logs/`.
