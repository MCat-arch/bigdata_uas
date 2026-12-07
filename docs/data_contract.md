# Data Contract — NYC Housing Model-Ready Dataset

Sumber: `data/input/nyc_housing_model_ready.csv`
Ukuran: 19.429 baris x 11 kolom, 2.096.580 byte
SHA256: `F50D7273408FE874011988C69B68251A872737BA2DFACD714EF63BCA3C80B2CB`
Diverifikasi ulang: 7 Desember 2026 (lihat `results/reports/input_validation.md`)

## Skema

| kolom | tipe di CSV | tipe di Spark | peran | perlakuan |
| --- | --- | --- | --- | --- |
| gross_square_feet | float | double | fitur numerik | dipertahankan, imputasi median |
| numfloors | float | double | fitur numerik | dipertahankan, imputasi median |
| property_age | float | double | fitur numerik | dipertahankan, imputasi median |
| lotarea | float | double | fitur numerik | dipertahankan, imputasi median |
| zip_price_index_oof | float | double | fitur numerik | dipertahankan, audit leakage |
| dist_midtown_km | float | double | fitur numerik | dipertahankan, imputasi median |
| dist_wall_street_km | float | double | fitur numerik | dipertahankan, imputasi median |
| borough_name | string | string | kategorikal | StringIndexer(handleInvalid=keep) + OneHotEncoder |
| family_type | string "N Family" | string -> int | numerik ordinal | mapping eksplisit 1/2/3, tanpa one-hot |
| sale_price | integer (USD) | long -> double | target | tidak diimputasi |
| data_split | string | string | metadata | tidak dipakai sebagai fitur |

## Aturan yang ditegakkan pipeline

1. `family_type` dipetakan ordinal: `1 Family` -> 1, `2 Family` -> 2,
   `3 Family` -> 3. Nilai di luar itu menggagalkan validasi.
2. `borough_name` tidak memiliki missing; `handleInvalid="keep"` tetap dipakai
   sebagai pengaman dan menambah satu bin one-hot yang selalu nol.
3. Imputasi median dipelajari hanya dari training (train-core saat tuning,
   seluruh training saat model final).
4. Target tidak diimputasi. Tidak ada baris target null atau <= 0.
5. `data_split` tidak pernah masuk feature vector.

## Keterbatasan yang tercatat

- Tidak ada kolom ZIP mentah, BBL, alamat, atau tanggal transaksi, sehingga
  `zip_price_index_oof` tidak dapat direkonstruksi atau diuji ulang dari file ini.
  Audit hanya dapat berbasis dokumentasi dan statistik deskriptif
  (`results/reports/zip_index_experiment.md`).
- 3 baris duplikat penuh (2 di train, 1 di test); seluruh duplikat berada di
  dalam split yang sama sehingga tidak mencampur train dan test.
- `property_age` memiliki 75 baris bernilai 0 (bangunan tahun valuasi) yang
  valid secara definisi; tidak dihapus.
