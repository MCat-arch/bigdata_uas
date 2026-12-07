# Kamus Fitur Model

Dokumen ini menjelaskan kolom-kolom pada `nyc_housing_model_ready.csv`.

| kolom | peran | tipe_data | keterangan | jumlah_kosong |
| --- | --- | --- | --- | --- |
| gross_square_feet | Fitur model | float64 | Luas bangunan dalam kaki persegi. | 110 |
| numfloors | Fitur model | float64 | Jumlah lantai bangunan. | 206 |
| property_age | Fitur model | float64 | Perkiraan umur properti pada tahun valuasi 2025. | 56 |
| lotarea | Fitur model | float64 | Luas tanah dalam kaki persegi. | 76 |
| zip_price_index_oof | Fitur model | float64 | Skor harga relatif ZIP terhadap borough, dibuat dengan skema out-of-fold agar target tidak bocor. | 0 |
| dist_midtown_km | Fitur model | float64 | Perkiraan jarak lurus properti ke titik acuan Midtown Manhattan dalam kilometer. | 0 |
| dist_wall_street_km | Fitur model | float64 | Perkiraan jarak lurus properti ke titik acuan Wall Street dalam kilometer. | 0 |
| borough_name | Fitur model | string | Nama borough atau wilayah besar tempat properti berada. | 0 |
| family_type | Fitur model | string | Kategori properti 1 Family, 2 Family, atau 3 Family. | 0 |
| sale_price | Target | int64 | Harga jual properti; menjadi target yang diprediksi. | 0 |
| data_split | Penanda train/test | object | Penanda baris sebagai data train atau test; bukan fitur model. | 0 |

## Catatan

- `sale_price` adalah target prediksi, bukan fitur input.
- `data_split` hanya penanda pembagian train/test, bukan fitur input.
- `zip_price_index_oof` adalah skor lokasi yang dihitung dengan skema out-of-fold.
- `unitsres` dan `unitstotal` dibahas dalam EDA, tetapi tidak masuk CSV model
  karena berasal dari snapshot PLUTO 2026.
