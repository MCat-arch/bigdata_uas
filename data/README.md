# Dokumentasi Folder `data/`

Dokumentasi ini menjelaskan isi folder `data/`, asal dataset, alur transformasi
dari data mentah sampai siap dilatih, serta peran setiap subfolder dan file
penting. Seluruh angka di bawah diambil dari file di folder ini dan dari log
eksekusi pipeline (`results/bigdata/logs/pipeline_run.json`), bukan perkiraan.

---

## 1. Ringkasan dataset

| Item | Keterangan |
| --- | --- |
| Objek | Transaksi jual-beli properti residensial (1/2/3 family) di New York City |
| Tahun transaksi | 2 Januari - 31 Desember 2025 |
| Sumber transaksi | NYC Citywide Property Sales (NYC Open Data) |
| Sumber atribut properti | PLUTO 26v2 (Primary Land Use Tax Lot Output), snapshot 2026 |
| Kunci integrasi | `BBL` (Borough-Block-Lot, 10 digit) |
| Baris transaksi mentah | 84.693 |
| Baris PLUTO mentah | 858.312 (108 kolom, diproyeksikan menjadi 26 kolom) |
| Baris transaksi bersih | 19.429 |
| Match rate Sales x PLUTO | 99,75% (48 transaksi tanpa pasangan PLUTO) |
| Target | `sale_price` (USD), rentang 10.000 - 46.000.000 |
| Split | 15.556 train / 3.873 test (80/20, GroupShuffleSplit per BBL, seed 42) |

Catatan sumber:

- File mentah disimpan apa adanya di `data/raw/` dan tidak diubah.
- Nama file PLUTO menyebut `26v2`; katalog NYC saat ini dapat menampilkan versi
  yang lebih baru. Analisis memakai snapshot 26v2 yang tersimpan di folder ini.
- Lisensi/ToS kedua portal belum dikonfirmasi secara tertulis di dalam repo;
  jangan menyatakan data "bebas lisensi" tanpa bukti.

---

## 2. Struktur folder

```
data/
├── raw/                  # unduhan asli, tidak diubah
│   ├── property_sales_2025_raw.csv
│   └── pluto_26v2_raw.csv
├── clean/                # ETL referensi (Notebook 1_3): pembanding paritas
│   ├── sales_clean.csv
│   ├── pluto_clean.csv
│   └── sales_pluto_merged.csv
├── input/                # dataset resmi yang dipakai pipeline XGBoost
│   └── nyc_housing_model_ready.csv
├── processed/            # hasil ETL Spark/Docker (CSV untuk inspeksi)
│   ├── sales_clean/sales_clean.csv
│   ├── pluto_clean/pluto_clean.csv
│   ├── sales_pluto_merged/sales_pluto_merged.csv
│   └── model_ready_candidate/model_ready_candidate.csv
├── interim/              # turunan antara pipeline pemodelan (Parquet)
│   ├── validated/nyc_housing_validated.parquet
│   └── prepared/{train_core,validation,test}/
├── output/               # hasil pemodelan dan eksperimen
│   ├── metrics/
│   ├── predictions/
│   └── experiment_results/
└── README.md             # dokumen ini
```

Folder `data/clean/` dan `data/processed/` berisi **konten yang identik sel per
sel** untuk `sales_clean`, `pluto_clean`, dan `sales_pluto_merged`. Perbedaannya
hanya format penulisan CSV (ukuran byte sedikit berbeda). `data/clean/` adalah
artefak ETL referensi dari notebook; `data/processed/` adalah hasil eksekusi
ulang pipeline Spark di Docker. Keduanya dipertahankan selama proses audit.

---

## 3. Alur data (data flow)

### 3.1 Jalur ETL Big Data (HDFS + Spark)

```
data/raw/property_sales_2025_raw.csv ─┐
                                      ├─ ingest_profile ─► HDFS /nyc-property/raw + staging
data/raw/pluto_26v2_raw.csv ──────────┘
        │
        ├─ clean_sales   → sales_clean   (84.693 → 19.429 baris, 32 kolom)
        └─ clean_pluto   → pluto_clean   (858.312 baris, 26 kolom)
                    │
                    └─ LEFT JOIN on bbl (many-to-one, tanpa row explosion)
                              ▼
                    sales_pluto_merged (19.429 baris, 61 kolom)
                              │
                              ├─ build_features: borough_name, property_age,
                              │  zip_price_index_oof (OOF 5-fold per BBL),
                              │  dist_midtown_km, dist_wall_street_km,
                              │  data_split (GroupShuffleSplit per BBL)
                              ▼
                    model_ready_candidate (19.429 baris, 11 kolom)
                              │
                              └─ validasi paritas vs data/clean/
```

Detail aturan tiap tahap:

| Tahap | Aturan utama | Output |
| --- | --- | --- |
| Ingest | Semua kolom dibaca sebagai string agar nol depan BBL tidak hilang; setiap kegagalan cast dihitung | `profiling.json/md` |
| Clean Sales | Trim; filter tahun 2025; regex kategori `(ONE\|TWO\|THREE) FAMILY`; harga >= 10.000; flag outlier log10-IQR; rekonsiliasi BBL bentukan vs bawaan memakai PLUTO; dedup 5 kolom; nilai 0/tahun mustahil menjadi null | `sales_clean` |
| Clean PLUTO | Ambil 26 kolom; normalisasi BBL 10 digit; 0 menjadi null pada `lotarea`, `bldgarea`, `numfloors`, `yearbuilt`; tahun 1700-2026; satu baris per BBL (nilai non-null terbanyak) | `pluto_clean` |
| Integrasi | Suffix `_pluto` pada kolom bentrok; LEFT JOIN; cek jumlah baris; fallback Sales untuk `lotarea`, `bldgarea`, `yearbuilt` | `sales_pluto_merged` |
| Fitur | `property_age = 2025 - yearbuilt`; ZIP index `100 x median ZIP / median borough` (minimal 30 transaksi per ZIP); dua jarak Haversine; split per BBL | `model_ready_candidate` |

### 3.2 Jalur pemodelan XGBoost

```
data/input/nyc_housing_model_ready.csv
        │  validate_input.py (cek skema, missing, duplikat, split)
        ▼
data/interim/validated/nyc_housing_validated.parquet
        │  preprocessing.py (Imputer median + StringIndexer + OneHotEncoder)
        ▼
data/interim/prepared/{train_core,validation,test}/   (Parquet)
        │  train_xgboost.py / two_stage.py
        ▼
data/output/{metrics,predictions,experiment_results}/
```

Penting: **input resmi model adalah `data/input/nyc_housing_model_ready.csv`**,
bukan `data/processed/model_ready_candidate/model_ready_candidate.csv`.
Keduanya sama pada 10 dari 11 kolom dan pada `data_split`, tetapi
`zip_price_index_oof` berbeda pada 13.953 dari 19.429 baris. Karena itu
benchmark XGBoost dan MLlib memakai dataset di `data/input/` (lihat bagian 7).

---

## 4. Peran file dan subfolder

### `data/raw/`

| File | Ukuran | Baris | Peran |
| --- | ---: | ---: | --- |
| `property_sales_2025_raw.csv` | 20,7 MB | 84.693 | Unduhan mentah NYC Property Sales 2025 (29 kolom) |
| `pluto_26v2_raw.csv` | 463,6 MB | 858.312 | Unduhan mentah PLUTO 26v2 (108 kolom) |

SHA256:

- `property_sales_2025_raw.csv`: `6E7C1B73ACC0CABE0AFF48F98768E117E6DBB23048786B8C0A598AA0C2E79B70`
- `pluto_26v2_raw.csv`: `4B31EE7ACBE5E4BD3DE089E95EB4D64388A82CAAFF184ED86C5A798F721A0654`

### `data/clean/`

ETL referensi (hasil Notebook 1_3) yang dipakai `src/bigdata/validate_outputs.py`
sebagai pembanding. Jangan dipakai sebagai input model.

| File | Ukuran | Baris | Peran |
| --- | ---: | ---: | --- |
| `sales_clean.csv` | 4,0 MB | 19.429 | Referensi sales bersih (32 kolom) |
| `pluto_clean.csv` | 122,2 MB | 858.312 | Referensi PLUTO bersih (26 kolom) |
| `sales_pluto_merged.csv` | 7,4 MB | 19.429 | Referensi hasil join (61 kolom); sebelumnya bernama `sales_pluto_merged (1).csv` |

### `data/input/`

| File | Ukuran | Baris | Peran |
| --- | ---: | ---: | --- |
| `nyc_housing_model_ready.csv` | 2,1 MB | 19.429 | Dataset resmi 11 kolom untuk seluruh pipeline XGBoost |

SHA256: `F50D7273408FE874011988C69B68251A872737BA2DFACD714EF63BCA3C80B2CB`

### `data/processed/`

Hasil ETL Spark yang dijalankan di Docker. CSV ditulis `coalesce(1)` agar mudah
diperiksa; salinan Parquet ada di HDFS `/nyc-property/processed/`.

| File | Ukuran | Baris | Peran |
| --- | ---: | ---: | --- |
| `sales_clean/sales_clean.csv` | 4,2 MB | 19.429 | Output `clean_sales` |
| `pluto_clean/pluto_clean.csv` | 122,2 MB | 858.312 | Output `clean_pluto` |
| `sales_pluto_merged/sales_pluto_merged.csv` | 7,4 MB | 19.429 | Output `integrate_sales_pluto` |
| `model_ready_candidate/model_ready_candidate.csv` | 2,1 MB | 19.429 | Output `build_features` (kandidat, bukan input model) |

### `data/interim/`

| Path | Peran |
| --- | --- |
| `validated/nyc_housing_validated.parquet` | Hasil `validate_input.py`: tipe data sudah benar, `family_type` ordinal 1/2/3, `sale_price` double |
| `prepared/train_core/` | 85% dari train (13.248 baris), dipakai fitting tuning dan perbandingan dua tahap |
| `prepared/validation/` | 15% dari train (2.308 baris), dipakai memilih konfigurasi |
| `prepared/test/` | 3.873 baris test, hanya untuk evaluasi akhir |

Masing-masing folder `prepared/` berisi satu file Parquet plus metadata Spark
(`_SUCCESS`, `.crc`). File `.crc` dan `_SUCCESS` adalah artefak Hadoop, bukan data.

### `data/output/`

| Subfolder | Isi | Peran |
| --- | --- | --- |
| `metrics/` | `final_test_metrics.json`, `two_stage_test_metrics.json`, `model_comparison.json`, `mllib_baseline_test_metrics.json`, `test_metrics_by_borough.csv` | Metrik evaluasi test dan perbandingan model |
| `predictions/` | `test_predictions.parquet` (baseline), `two_stage_test_predictions.parquet`, `mllib_baseline_test_predictions.parquet` | Prediksi test per model, dipakai untuk analisis error dan grafik |
| `experiment_results/` | `candidate_screening.csv`, `random_search_trials.csv`, `zip_index_comparison.csv`, `zip_index_audit.json`, `dataset_size_runtime*.csv`, `enrichment_holdout.csv`, `dataset_size_environment.json` | Hasil eksperimen tuning, ablasi ZIP, ukuran data, dan enrichment |

Metrik test yang tercatat:

| Model | MAE (USD) | RMSE (USD) | R² | MAPE |
| --- | ---: | ---: | ---: | ---: |
| XGBoost baseline satu tahap | 294.691 | 984.221 | 0,5774 | 37,78% |
| XGBoost dua tahap | 286.455 | 917.717 | 0,6326 | 37,16% |
| MLlib LinearRegression | 366.537 | 1.081.023 | 0,4901 | - |
| MLlib GBTRegressor | 320.436 | 1.019.131 | 0,5469 | - |

---

## 5. Kolom dataset siap model (11 kolom)

| Kolom | Tipe | Deskripsi | Missing |
| --- | --- | --- | ---: |
| `gross_square_feet` | double | Luas bangunan (kaki persegi) | 110 |
| `numfloors` | double | Jumlah lantai bangunan | 206 |
| `property_age` | double | Umur properti: 2025 - `yearbuilt` (0-225) | 56 |
| `lotarea` | double | Luas tanah (kaki persegi) | 76 |
| `zip_price_index_oof` | double | Indeks harga relatif: 100 x median ZIP / median borough; train dihitung out-of-fold 5 fold per BBL, test memakai train | 0 |
| `dist_midtown_km` | double | Jarak Haversine ke Midtown, Manhattan | 0 |
| `dist_wall_street_km` | double | Jarak Haversine ke Wall Street, Manhattan | 0 |
| `borough_name` | string | Manhattan, Bronx, Brooklyn, Queens, Staten Island | 0 |
| `family_type` | string/int | 1 Family, 2 Family, 3 Family (ordinal 1/2/3) | 0 |
| `sale_price` | long/double | Harga transaksi (USD), target | 0 |
| `data_split` | string | `train` atau `test` | 0 |

Sebaran borough: Queens 7.918, Brooklyn 5.572, Staten Island 3.566, Bronx 2.136,
Manhattan 237. Sampel Manhattan jauh lebih kecil, sehingga error di borough itu
paling tidak stabil.

Sebaran `family_type`: 1 Family 10.022, 2 Family 7.370, 3 Family 2.037.

## 6. Kolom penting pada data mentah dan hasil join

- **Sales (29 kolom)** memuat identitas transaksi (`bbl`, `borough`, `block`,
  `lot`, `address`, `apartment_number`, `sale_date`, `sale_price`), atribut
  bangunan saat transaksi (`building_class_at_time_of`,
  `building_class_category`, `tax_class_at_time_of_sale`), luas
  (`land_square_feet`, `gross_square_feet`), tahun (`year_built`), unit
  (`residential_units`, `commercial_units`, `total_units`), serta lokasi
  (`latitude`, `longitude`, `zip_code`, `community_board`, `council_district`,
  `nta`, `census_tract_2020`).
- **PLUTO (26 kolom terpilih)** memuat `bbl`, `address`, `postcode`,
  `bldgclass`, `landuse`, `zonedist1`, `ownertype`, `lotarea`, `bldgarea`,
  `resarea`, `numbldgs`, `numfloors`, `unitsres`, `unitstotal`, `lotfront`,
  `lotdepth`, `bldgfront`, `bldgdepth`, `assessland`, `assesstot`, `yearbuilt`,
  `yearalter1`, `yearalter2`, `latitude`, `longitude`.
- **Hasil join (61 kolom)** menggabungkan keduanya. Kolom bentrok diberi akhiran
  `_pluto` (`address_pluto`, `borough_pluto`, `latitude_pluto`,
  `longitude_pluto`), ditambah `pluto_matched`, `price_outlier_flag`,
  `borough_code`, `family_type`, dan penanda sumber `lotarea_src`,
  `bldgarea_src`, `yearbuilt_src`.
- **Fitur yang sengaja tidak dipakai model**: `assesstot`, `assessland`,
  `unitsres`, `unitstotal`, `bldgarea` (duplikat `gross_square_feet`). Nilai
  assessment/units berasal dari snapshot 2026, setelah transaksi 2025, sehingga
  berisiko *time leakage*. Fitur ini hanya dipakai untuk EDA.

---

## 7. Kualitas data dan catatan penting

1. **Duplikasi baris**: dataset model-ready memuat 3 baris duplikat penuh; ketiga
   baris berada di split yang sama sehingga tidak mencemari train/test.
2. **Split bebas kebocoran**: GroupShuffleSplit per BBL menghasilkan 0 BBL yang
   muncul di train dan test (15.100 grup train, 3.776 grup test).
3. **ZIP index**: 499 nilai unik pada input model (rentang 55,46-491,53).
   Artefak OOF pada `model_ready_candidate` tidak identik dengan input model
   (13.953 baris berbeda). Skema OOF tidak dapat dihitung ulang dari CSV input
   karena tidak ada kolom ZIP/tanggal mentah di sana.
4. **Nilai ekstrem dipertahankan**: luas bangunan maksimum 43.504 sqft, luas
   tanah maksimum 88.945 sqft, harga maksimum 46 juta USD. Model memakai
   `reg:squarederror`; transaksi ekstrem sangat memengaruhi RMSE/R², sedangkan
   MAE lebih stabil.
5. **PLUTO `lotarea`**: nilai bertanda ribuan seperti `4,000` gagal dikonversi
   dan menjadi null pada referensi (98,57% pada PLUTO bersih). Setelah fallback
   ke `land_square_feet`, null `lotarea` pada hasil join turun menjadi 0,39%.
   Perbaikan parser disarankan, tetapi akan mengubah dataset kandidat sehingga
   menunggu persetujuan.
6. **Manhattan**: hanya 237 baris; error test jauh lebih tinggi daripada borough
   lain. Jangan menafsirkan performa borough secara seragam.

---

## 8. Cara mereproduksi isi folder ini

Semua perintah dijalankan dari root proyek dengan Docker (lihat
`docs/bigdata/docker_guide.md`).

```bash
# 1. ETL mentah -> data/processed + HDFS
docker compose exec bigdata bash -lc 'cd /workspace/src && PYTHONPATH=$PWD python -m bigdata.run_pipeline'

# 2. Validasi paritas vs data/clean
docker compose exec bigdata python scripts/run_bigdata_validation.py

# 3. Validasi input model -> data/interim/validated
docker compose exec bigdata python src/preparation/validate_input.py

# 4. Preprocessing -> data/interim/prepared
docker compose exec bigdata python src/core/preprocessing.py
```

File di `data/output/` dihasilkan oleh `train_xgboost.py`, `two_stage.py`,
`compare_models.py`, `evaluate.py`, dan skrip eksperimen di `src/`.

---

## 9. Status audit (sudah dijalankan)

| Tindakan | Status |
| --- | --- |
| Menghapus 22 file `__pycache__` (260 KB) | Selesai |
| Menghapus 21 metadata Spark (`.crc` + `_SUCCESS`, 13 KB) | Selesai |
| Mengganti nama `sales_pluto_merged (1).csv` menjadi `sales_pluto_merged.csv` | Selesai |
| Mempertahankan `data/clean/` sebagai referensi independen | Selesai |
| Menyesuaikan `validate_outputs.py` dengan nama file baru | Selesai |
| Merestrukturisasi `src/` menjadi paket modular | Selesai |

Catatan yang masih berlaku:

- Artefak `models/` dan `results/` sudah disertakan di root bundle, sehingga
  `evaluation/evaluate.py` dan `modeling/two_stage.py --mode reload-check`
  dapat dijalankan bila dependensi Spark/XGBoost tersedia.
- `data/clean/` dan `data/processed/` tetap identik isinya. `data/clean/`
  dipertahankan karena menjadi pembanding paritas ETL, bukan input model.
- Untuk penjelasan kode dan urutan eksekusi, lihat [`src/README.md`](../src/README.md).
