# Tinjauan Literatur dan Dasar Hyperparameter

Ringkasan ini mengikuti plan bagian 5.2. Angka yang tidak dilaporkan langsung
oleh paper ditandai sebagai penyesuaian rancangan eksperimen.

## 1. Sharma, Harsora, & Ogunleye (2024)
"An Optimal House Price Prediction Algorithm: XGBoost." *Analytics*, 3(1), 30–45.
DOI: https://doi.org/10.3390/analytics3010003

- Dataset Ames, Iowa; membandingkan beberapa algoritma dan memakai GridSearchCV.
- Tabel tuning melaporkan `objective=reg:squarederror`, `gamma=0.001`,
  `max_depth=10`, `min_child_weight=50`, `subsample=1`.
- Tabel tidak menyajikan satu konfigurasi lengkap; `min_child_weight=50`
  perlu diuji, bukan diasumsikan cocok untuk dataset ini.

## 2. Kmen, Navratil, & Giannopoulos (2024)
"Location, Location, Location: The Power of Neighborhoods for Apartment Price
Predictions Based on Transaction Data." *ISPRS IJGI*, 13(12), 425.
DOI: https://doi.org/10.3390/ijgi13120425

- 83.527 transaksi apartemen Vienna; randomized search 50 iterasi, 5-fold.
- Search space: `n_estimators` 200–2000; `max_depth` 9–16;
  `learning_rate` 0.001–0.075; `min_child_weight` 4–9; `gamma` 0.1–0.4;
  `subsample` 0.5–0.9; `colsample_bytree` 0.6–1.0.
- Kedalaman tinggi pada studi ini tidak otomatis cocok untuk dataset kecil
  dengan 9 fitur.

## 3. Neves, Aparicio, & de Castro Neto (2024)
"The Impacts of Open Data and eXplainable AI on Real Estate Price Predictions
in Smart Cities." *Applied Sciences*, 14(5), 2209.
DOI: https://doi.org/10.3390/app14052209

- Properti Lisbon, XGBoost + Optuna, split 80:20, 10-fold CV pada training,
  100 trial, MAE sebagai objective, early stopping.
- Baseline optimum: `n_estimators=1961`, `max_depth=8`, `learning_rate=0.007`,
  `subsample=0.74`, `colsample_bytree=0.57`, `gamma=0.27`, `reg_lambda=1.84`,
  `reg_alpha=2.23`, `min_child_weight=3`.
- Jumlah tree tinggi + learning rate rendah menaikkan runtime; dipakai sebagai
  rujukan, bukan nilai final.

## 4. SHAP-Based XGBoost untuk Wuxi, China
*Journal of Urban Planning and Development* (ASCE).
DOI: https://doi.org/10.1061/JUPDDM.UPENG-6956

- Informasi tabel terindeks melaporkan `n_estimators=200`, `max_depth=6`,
  `learning_rate=0.1`, `subsample=0.8`, `colsample_bytree=0.8`.
- Halaman penerbit tidak dapat dibuka penuh saat penelusuran; rincian lain
  tidak dikutip.

## 5. Kandidat yang dipakai

| parameter | A (Wuxi-inspired) | B (moderate) | C (Lisbon-inspired) |
| --- | --- | --- | --- |
| n_estimators | 200 | 500 | 1000 |
| max_depth | 6 | 4 | 8 |
| learning_rate | 0.10 | 0.05 | 0.02 |
| min_child_weight | 4 | 5 | 8 |
| subsample | 0.80 | 0.80 | 0.72 |
| colsample_bytree | 0.80 | 0.80 | 0.60 |
| gamma | 0.10 | 0.10 | 0.20 |
| reg_alpha | 0.0 | 0.0 | 1.0 |
| reg_lambda | 1.0 | 1.5 | 2.0 |

Angka A, B, dan C adalah adaptasi rancangan, bukan konfigurasi lengkap yang
dilaporkan paper. Parameter final dipilih dari validation dataset ini, bukan
diklaim sebagai optimum universal.
