# Preprocessing Report

Generated (UTC): 2026-12-07T03:23:35+00:00

## Baris per split

| split | baris | feature vector null |
| --- | --- | --- |
| train_core | 13,248 | 0 |
| validation | 2,308 | 0 |
| test | 3,873 | 0 |

## Konfigurasi
- Numerik: gross_square_feet, numfloors, property_age, lotarea, zip_price_index_oof, dist_midtown_km, dist_wall_street_km, family_type
- Kategorikal: borough_name (StringIndexer handleInvalid=keep + OneHotEncoder)
- family_type: ordinal numerik 1/2/3 (1 Family, 2 Family, 3 Family), tanpa one-hot
- Imputasi median (di-fit pada train-core): {'gross_square_feet': 1800.0, 'numfloors': 2.0, 'property_age': 91.0, 'lotarea': 2500.0, 'zip_price_index_oof': 100.0, 'dist_midtown_km': 16.297143440208522, 'dist_wall_street_km': 15.250524658805606, 'family_type': 1.0}
- Label borough: ['Queens', 'Brooklyn', 'Staten Island', 'Bronx', 'Manhattan']
- Ukuran feature vector: 14
  (StringIndexer handleInvalid=keep menambah satu bin one-hot untuk nilai tak dikenal; karena borough_name tidak memiliki missing, bin tersebut selalu nol)
- Seed: 42; validasi 15% dari train

## Catatan leakage
- Pipeline di-fit hanya pada train-core; validation dan test hanya ditransform.
- Test tidak pernah dipakai untuk fitting imputasi/encoding.
