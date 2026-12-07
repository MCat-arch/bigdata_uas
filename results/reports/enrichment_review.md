# Tinjauan dan Uji Fitur Enrichment

Tanggal: 7 Desember 2026
Sumber data mentah: `sales_pluto_merged.csv` (19.429 x 61)
Dataset model: `nyc_housing_model_ready.csv` (19.429 x 11)

## 1. Verifikasi kesesuaian data

- Harga dan urutan baris data mentah identik dengan dataset model-ready.
- Split BBL dari notebook (`GroupShuffleSplit`, test 20%, seed 42) berhasil
  direproduksi persis: **0 dari 19.429 baris** meleset.
- Train 15.556 baris; test 3.873 baris.
- Karena itu fitur mentah dapat ditempelkan per posisi tanpa join yang berisiko.

## 2. Kandidat dan kualitas kolom

| kolom | missing | kategori | status waktu | putusan |
| --- | --- | --- | --- | --- |
| `building_class_at_time_of` | 0 | 18 | tercatat saat transaksi | diuji |
| `bldgclass` | 48 | 34 | snapshot PLUTO 2026 | tidak diuji; 97,6% sama dengan versi at-sale |
| `zonedist1` | 57 | 82 (29 setelah rare) | snapshot PLUTO 2026; zoning stabil | diuji, hati-hati |
| `nta` | 224 | 186 | lokasi saat transaksi | diuji |
| `community_board` | 224 | 58 | lokasi saat transaksi | diuji |
| `council_district` | 224 | 51 | lokasi saat transaksi | diuji |
| `physical_pluto` | 48–83 | — | snapshot PLUTO 2026 | diuji, ditolak |
| `residential_units`, `total_units` | 76 | 10 | snapshot PLUTO 2026, setelah transaksi 2025 | hanya diagnostik |
| `assesstot`, `assessland` | 48 | — | snapshot 2026; hampir menyontek harga | tidak dipakai |
| `yearalter1` | 1.848 | 1 nilai (0) | tidak informatif | ditolak |
| `tax_class_at_time_of_sale` | 0 | 1 nilai | konstan | ditolak |
| `landuse` | 49 | 9, 86% nilai 1 | lemah (eta² 0,040) | ditolak |

## 3. Protokol uji

- Train dipecah lagi: **13.222 train-core / 2.334 validation** (holdout 15%, seed 42).
- Baseline: 9 fitur model saat ini (8 numerik + borough one-hot).
- Setiap varian menambah satu kelompok fitur; semua memakai imputasi median,
  one-hot dengan kategori jarang (<30) digabung, dan parameter XGBoost final
  yang sama.
- Metrik utama: MAE validation. Test tidak disentuh.
- Robustness: bootstrap 2.000 resample dan 5-fold CV pada seluruh train.

## 4. Hasil holdout (validation)

| varian | fitur tambahan | MAE | Δ MAE | Δ % |
| --- | --- | --- | --- | --- |
| bldg_class+zoning+nta | building_class_at_time_of, zonedist1, nta | **284.049** | +6.495 | +2,24% |
| location_all | nta, community_board, council_district | 285.812 | +4.732 | +1,63% |
| units_2026_snapshot_leaky | residential_units, total_units | 286.091 | +4.453 | +1,53% |
| community_board | community_board | 287.366 | +3.179 | +1,09% |
| bldg_class+zoning | building_class_at_time_of, zonedist1 | 287.564 | +2.981 | +1,03% |
| nta | nta | 288.286 | +2.258 | +0,78% |
| council_district | council_district | 288.532 | +2.012 | +0,69% |
| bldg_class_at_sale | building_class_at_time_of | 289.055 | +1.489 | +0,51% |
| zoning | zonedist1 | 289.854 | +690 | +0,24% |
| base | — | 290.544 | 0 | 0,00% |
| physical_pluto | bldgfront, bldgdepth, lotfront, lotdepth, numbldgs | 291.325 | −781 | −0,27% |

## 5. Robustness

Bootstrap 95% CI untuk selisih MAE (positif = varian lebih baik):

| varian | Δ MAE | CI 95% | P(lebih baik) |
| --- | --- | --- | --- |
| bldg_class+zoning+nta | +6.468 | [+245; +12.978] | 0,980 |
| location_all | +4.688 | [−807; +10.514] | 0,953 |
| units_2026_snapshot_leaky | +4.473 | [−546; +9.263] | 0,957 |
| community_board | +3.105 | [−1.004; +7.147] | 0,925 |
| bldg_class+zoning | +2.983 | [−2.450; +8.457] | 0,870 |

Hanya `bldg_class+zoning+nta` yang CI-nya tidak melewati nol, dan itu pun
mepet (+245 USD). Artinya bukti masih lemah.

5-fold CV pada seluruh train menguatkan arah yang sama:

| varian | MAE CV | Δ MAE | Δ % |
| --- | --- | --- | --- |
| base | 283.169 | 0 | 0,00% |
| bldg_class+zoning | 279.084 | +4.085 | +1,44% |
| community_board | 278.864 | +4.305 | +1,52% |
| location_all | 277.232 | +5.937 | +2,10% |
| bldg_class+zoning+nta | 277.467 | +5.702 | +2,01% |
| units_2026_snapshot_leaky | 277.150 | +6.019 | +2,13% |

## 6. Apakah menolong segmen yang lemah?

Holdout:

| segmen | base | bldg+zoning+nta | location_all |
| --- | --- | --- | --- |
| < 500k (n=218) | 440.241 | 441.642 | 437.149 |
| 500k–2 juta (n=1.949) | 180.407 | 179.413 | 179.845 |
| 2–5 juta (n=137) | 852.138 | 800.649 | 857.844 |
| ≥ 5 juta (n=30) | 3.793.391 | 3.577.611 | 3.458.190 |
| Manhattan (n=23) | 2.642.700 | 2.625.973 | 2.433.991 |

Rumah murah **tidak membaik** (bahkan sedikit memburuk pada bldg+zoning+nta).
Segmen mahal dan Manhattan membaik, tetapi n-nya sangat kecil (23–30 baris),
jadi angka ini tidak stabil.

## 7. Fitur mana yang benar-benar dipakai model

Importance gain varian `bldg_class+zoning+nta`:

| fitur | % |
| --- | --- |
| borough_name | 41,32 |
| nta | 25,60 |
| zonedist1 | 11,26 |
| building_class_at_time_of | 9,90 |
| dist_midtown_km | 3,61 |
| dist_wall_street_km | 2,72 |
| gross_square_feet | 1,53 |
| zip_price_index_oof | 1,37 |
| fitur properti lain | < 1,2 masing-masing |

Model memang memakai fitur baru, terutama NTA. Tetapi gain akhirnya kecil
karena NTA sangat tumpang tindih dengan borough + ZIP index + jarak.

## 8. Putusan

**Ada fitur enrichment yang sah, tetapi dampaknya kecil.**

1. **Layak dicoba:** `building_class_at_time_of` + `zonedist1` + `nta`.
   Perkiraan realistis: **turun MAE sekitar 2%**, bukan 15–25%.
2. **Tidak layak:** `assesstot`, `assessland`, `unitsres`, `unitstotal`
   (leakage waktu 2026), `bldgarea` (duplikat luas bangunan), `physical_pluto`
   (tidak menolong), `yearalter1`/`tax_class` (tidak informatif).
3. **`community_board`/`council_district`** memberi gain lebih kecil dari NTA
   dan tumpang tindih; tidak perlu ditambahkan jika NTA sudah masuk.
4. **Bias rumah murah tidak terselesaikan** oleh fitur-fitur ini. Masalahnya
   bukan lokasi/tipe bangunan, melainkan kondisi interior, renovasi, dan
   kualitas yang tidak ada di data.

## 9. Catatan metodologis

- Baseline holdout 290.544 USD berbeda dari validation Spark 271.324 USD karena
  split holdout ini baru (bukan `randomSplit` Spark) dan memakai implementasi
  sklearn. Perbandingan antar-varian tetap valid karena semuanya memakai split
  dan preprocessing yang sama.
- `zonedist1` dan `physical_pluto` berasal dari snapshot PLUTO 2026. Zoning
  praktis stabil, tetapi tetap ada risiko waktu; `building_class_at_time_of`
  dan NTA tidak memiliki masalah itu.
- Test belum dievaluasi untuk varian enrichment. Satu kali evaluasi test
  sebaiknya dilakukan hanya setelah keputusan untuk mengadopsi fitur.

## 10. File hasil

- `results/reports/enrichment_experiment.{json,md}` — hasil holdout semua varian
- `results/reports/enrichment_deepdive.{json,md}` — bootstrap, CV, segmen, importance
- `data/output/experiment_results/enrichment_holdout.csv`
- `results/figures/enrichment_delta.png`, `enrichment_bootstrap.png`
- Skrip: `src/run_enrichment_experiment.py`, `src/enrichment_deepdive.py`
