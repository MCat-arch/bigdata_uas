# Dokumentasi Kode `src/`

Folder ini berisi seluruh kode pipeline proyek valuasi properti NYC. Ada dua
jalur yang terpisah tetapi berbagi konfigurasi dan data referensi:

1. **Jalur ETL Big Data** (`bigdata/`): CSV mentah di HDFS -> pembersihan ->
   join BBL -> feature engineering -> dataset kandidat + EDA + baseline MLlib.
2. **Jalur pemodelan** (`preparation/`, `modeling/`, `evaluation/`,
   `experiments/`): dataset 11 kolom -> validasi -> preprocessing -> XGBoost
   baseline / dua tahap -> evaluasi dan eksperimen.

Keduanya tidak saling mengimpor. `bigdata/` memakai konfigurasi HDFS sendiri
(`bigdata/config.py`), sedangkan jalur pemodelan memakai `core/config.py`.

---

## 1. Struktur folder

```
src/
├── core/                 # konfigurasi, SparkSession, preprocessing bersama
│   ├── config.py
│   ├── spark_session.py
│   └── preprocessing.py
├── preparation/          # validasi input sebelum training
│   └── validate_input.py
├── modeling/             # pelatihan model
│   ├── train_xgboost.py
│   └── two_stage.py
├── evaluation/           # evaluasi dan perbandingan model
│   ├── compare_models.py
│   └── evaluate.py
├── experiments/          # eksperimen ablasi, ukuran data, enrichment
│   ├── run_zip_experiment.py
│   ├── run_size_experiment.py
│   ├── run_enrichment_experiment.py
│   └── enrichment_deepdive.py
├── diagnostics/          # pemeriksaan environment
│   ├── smoke_test.py
│   └── environment_report.py
├── bigdata/              # ETL HDFS + Spark MLlib
├── notebooks/            # viewer hasil (tidak menjalankan Spark)
└── README.md
```

Setiap subfolder memiliki `README.md` dengan format **Input / Proses / Output**
untuk setiap modul.

---

## 2. Modul inti (`core/`)

| Modul | Peran |
| --- | --- |
| `config.py` | Menentukan `PROJECT_ROOT`, seluruh path data/model/hasil, daftar fitur, pemetaan `family_type`, ruang hyperparameter, konfigurasi Spark, dan `ensure_dirs()` |
| `spark_session.py` | Membuat `SparkSession` local mode dengan driver memory 5 GB, 8 shuffle partition, dan zona waktu UTC |
| `preprocessing.py` | Pipeline `Imputer(median)` + `StringIndexer` + `OneHotEncoder` + `VectorAssembler`; juga membagi train menjadi train-core/validation |

`core/config.py` menghitung root proyek dari `Path(__file__).resolve().parents[2]`,
yaitu folder `Kelompok Big Data/`. Semua path lain diturunkan dari situ, jadi
skrip tidak bergantung pada direktori kerja saat dijalankan.

---

## 3. Urutan eksekusi end-to-end

Semua perintah dijalankan dari root `Kelompok Big Data/` dengan container
Docker yang sudah aktif (`docker compose up -d`).

### 3.1 Jalur pemodelan XGBoost

```bash
# 0. Cek environment (opsional)
python src/diagnostics/smoke_test.py
python src/diagnostics/environment_report.py

# 1. Validasi input -> data/interim/validated/
python src/preparation/validate_input.py

# 2. Preprocessing -> data/interim/prepared/ + models/preprocessing_pipeline
python src/core/preprocessing.py

# 3. Tuning (hanya train-core/validation)
python src/modeling/train_xgboost.py --mode candidate-screening
python src/modeling/train_xgboost.py --mode tune

# 4. Model final + evaluasi test sekali
python src/modeling/train_xgboost.py --mode final
python src/evaluation/evaluate.py --mode reports

# 5. Model dua tahap
python src/modeling/two_stage.py --mode validation
python src/modeling/two_stage.py --mode final
python src/modeling/two_stage.py --mode reload-check

# 6. Bandingkan baseline vs dua tahap
python src/evaluation/compare_models.py
```

### 3.2 Eksperimen

```bash
python src/experiments/run_zip_experiment.py
python src/experiments/run_size_experiment.py
python src/experiments/run_enrichment_experiment.py
python src/experiments/enrichment_deepdive.py
```

`run_enrichment_experiment.py` membaca
`data/processed/sales_pluto_merged/sales_pluto_merged.csv`, bukan lagi path
absolut di luar proyek.

### 3.3 Jalur Big Data (HDFS + Spark)

Jalankan sebagai modul dengan `src/` sebagai package root:

```bash
cd src
PYTHONPATH=$PWD python -m bigdata.run_pipeline
PYTHONPATH=$PWD python -m bigdata.train_mllib
```

Validasi dan EDA memakai skrip di root proyek:

```bash
python scripts/run_bigdata_validation.py
python scripts/run_bigdata_eda.py
```

---

## 4. Cara skrip menemukan modul

Setiap skrip yang dapat dijalankan langsung menambahkan folder `src/` ke
`sys.path` sebelum mengimpor paket:

```python
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
```

Karena itu perintah seperti `python src/modeling/train_xgboost.py` tetap bekerja
tanpa perlu mengatur `PYTHONPATH` manual. Import antarpaket memakai nama absolut
dari `src/`, misalnya:

```python
from core import config as cfg
from core import preprocessing as prep
from modeling.train_xgboost import make_estimator
from experiments.run_enrichment_experiment import build_matrix
```

---

## 5. Kontrak data utama

| Input | Kolom wajib |
| --- | --- |
| `data/input/nyc_housing_model_ready.csv` | `gross_square_feet`, `numfloors`, `property_age`, `lotarea`, `zip_price_index_oof`, `dist_midtown_km`, `dist_wall_street_km`, `borough_name`, `family_type`, `sale_price`, `data_split` |
| `data/interim/validated/nyc_housing_validated.parquet` | Skema yang sama; `family_type` sudah ordinal 1/2/3, `sale_price` double |
| `data/processed/sales_pluto_merged/sales_pluto_merged.csv` | 61 kolom hasil join, dipakai eksperimen enrichment |

Fitur model: 8 numerik + one-hot `borough_name` = 14 elemen vektor.
`family_type` tetap ordinal dan tidak di-one-hot.

---

## 6. Artefak yang dihasilkan

| Artefak | Path |
| --- | --- |
| Model baseline | `models/final_xgboost_spark` + `models/final_preprocessing_pipeline` |
| Model dua tahap | `models/two_stage/{preprocessor,classifier,regressor_low,regressor_high}` |
| Prediksi test | `data/output/predictions/*.parquet` |
| Metrik | `data/output/metrics/*.json` |
| Laporan | `results/reports/*.md` |
| Grafik | `results/figures/*.png` |
| Log | `results/logs/*` |
| Output Big Data | `data/processed/`, `results/bigdata/` |

---

## 7. Catatan dan batasan

- `bigdata/` sengaja tidak diubah strukturnya dan tetap dijalankan dengan
  `python -m` karena seluruh import-nya relatif terhadap paket.
- Spark berjalan pada `local[*]`; ini bukan bukti skalabilitas cluster.
- `requirements.txt` berada di root proyek, bukan di folder ini.
