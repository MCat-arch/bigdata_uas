# `src/preparation/` — Validasi Input

## `validate_input.py`

**Input:**
- `data/input/nyc_housing_model_ready.csv` (11 kolom, 19.429 baris)
- Skema eksplisit `INPUT_SCHEMA` dan daftar kolom wajib dari `core/config.py`

**Proses:**
- Menghitung SHA256 dan ukuran file input.
- Memeriksa kolom wajib/hilang/tambahan, jumlah baris, dan tipe data.
- Menghitung missing value per kolom, duplikasi baris penuh, dan sebaran
  `data_split`.
- Memeriksa nilai `family_type` terhadap pemetaan 1/2/3, memastikan
  `sale_price` tidak null dan > 0.
- Menghitung statistik deskriptif (min, q25, median, q75, max, mean, std) untuk
  7 fitur numerik + target.
- Mencatat nilai ekstrem (luas/lantai/umur non-positif, luas > 10.000 sqft,
  lot > 100.000 sqft) tanpa menghapus baris.
- Mengubah `family_type` menjadi ordinal 1/2/3 dan `sale_price` menjadi double,
  lalu menulis dataset tervalidasi.

**Output:**
- `data/interim/validated/nyc_housing_validated.parquet`
- `results/reports/input_validation.json`
- `results/reports/input_validation.md`

Kode keluar `0` bila status **PASS**, `2` bila ada masalah yang menggagalkan
validasi (misalnya kolom wajib hilang atau target tidak valid).
