# Discrepancy Report — Pipeline Big Data vs Referensi

Referensi: `data/clean/` (ETL Notebook 1_3) dan `data/input/nyc_housing_model_ready.csv`.
Toleransi numerik 1e-6; teks dibandingkan persis.

## sales_clean: IDENTIK

- Baris referensi: 19,429 | pipeline: 19,429
- Total sel tidak cocok: 0

## pluto_clean: IDENTIK

- Baris referensi: 858,312 | pipeline: 858,312
- Total sel tidak cocok: 0

## merged: IDENTIK

- Baris referensi: 19,429 | pipeline: 19,429
- Total sel tidak cocok: 0

## model_ready: BERBEDA

- Baris referensi: 19,429 | pipeline: 19,429
- Total sel tidak cocok: 13,953
- Kolom berbeda: `zip_price_index_oof` (13,953)
- Contoh: [{"column": "zip_price_index_oof", "reference": [154.201681, 125.0, 209.690508], "pipeline": [145.833333, 129.175947, 225.531915]}]
