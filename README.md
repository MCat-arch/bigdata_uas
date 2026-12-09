# NYC Property Valuation — Apache Spark, HDFS, dan XGBoost

Repositori kode untuk estimasi `sale_price` properti residensial New York City
tahun 2025. Pipeline ETL berjalan di atas HDFS dan Apache Spark, sedangkan
pemodelan memakai `xgboost.spark.SparkXGBRegressor` dalam Spark ML Pipeline.

## Struktur proyek

```text
data/
  raw/                    # CSV mentah resmi, tidak diubah (tidak di-commit)
    property_sales_2025_raw.csv
    pluto_26v2_raw.csv
  clean/                  # ETL referensi untuk pembanding paritas
  input/                  # nyc_housing_model_ready.csv (input pemodelan)
  interim/                # validated + prepared Parquet
  processed/              # sales_clean, pluto_clean, sales_pluto_merged,
                          # model_ready_candidate
  output/                 # prediksi, metrik, hasil eksperimen
models/                   # artefak Spark ML (tidak di-commit)
results/                  # laporan, grafik, log (tidak di-commit)
scripts/                  # setup HDFS/Docker, validasi, EDA, resume pipeline
src/
  core/                   # config, SparkSession, preprocessing bersama
  preparation/            # validasi input
  modeling/               # XGBoost baseline + dua tahap
  evaluation/             # evaluasi dan perbandingan model
  experiments/            # ablasi ZIP, ukuran data, enrichment
  diagnostics/            # smoke test dan environment report
  bigdata/                # ETL HDFS + Spark + baseline MLlib
  notebooks/              # notebook pendamping (viewer hasil)
Dockerfile
compose.yaml
requirements.txt
```

`data/`, `models/`, `results/`, serta berkas draf artikel tidak disimpan di Git
karena ukuran dan sifatnya. Struktur lokal tetap mengikuti pembagian di atas.

## Lapisan HDFS

HDFS dijalankan sebagai layanan pseudo-distributed pada satu container Docker
Compose. Lapisan yang dibuat oleh `scripts/docker-entrypoint.sh`:

```text
/nyc-property/raw/property_sales/sales_2025.csv
/nyc-property/raw/pluto/pluto_26v2.csv
/nyc-property/staging/                # Parquet awal, seluruh kolom string
/nyc-property/processed/
  sales_clean/
  pluto_clean/
  sales_pluto_merged/
  model_ready_candidate/
/nyc-property/analytics/eda/
```

Path mentah dan aturan ETL didefinisikan di `src/bigdata/config.py`.

## Menjalankan

```bash
docker compose up -d --build
docker exec nyc-property-bigdata hdfs dfs -ls -h /nyc-property/raw
```

Jalur pemodelan (dari root proyek):

```bash
python src/diagnostics/smoke_test.py
python src/preparation/validate_input.py
python src/core/preprocessing.py
python src/modeling/train_xgboost.py --mode candidate-screening
python src/modeling/train_xgboost.py --mode tune
python src/modeling/train_xgboost.py --mode final
python src/evaluation/evaluate.py --mode reports
python src/modeling/two_stage.py --mode validation
python src/modeling/two_stage.py --mode final
python src/modeling/two_stage.py --mode reload-check
python src/evaluation/compare_models.py
```

Eksperimen:

```bash
python src/experiments/run_zip_experiment.py
python src/experiments/run_size_experiment.py
python src/experiments/run_enrichment_experiment.py
python src/experiments/enrichment_deepdive.py
```

Jalur Big Data dijalankan sebagai modul:

```bash
cd src
PYTHONPATH=$PWD python -m bigdata.run_pipeline
PYTHONPATH=$PWD python -m bigdata.train_mllib
```

Validasi dan EDA memakai skrip di root:

```bash
python scripts/run_bigdata_validation.py
python scripts/run_bigdata_eda.py
```

## Dokumentasi

- [`src/README.md`](src/README.md) — arsitektur kode, urutan eksekusi, konvensi import
- [`data/README.md`](data/README.md) — asal data, alur transformasi, kamus kolom

## Catatan

- HDFS memakai `dfs.replication=1` dan Spark berjalan pada `local[*]`; ini bukan
  bukti skalabilitas cluster multi-node.
- Test set dievaluasi sekali setelah hyperparameter dibekukan.
- Notebook di `src/notebooks/` hanya menampilkan hasil; perhitungan berat tetap
  dijalankan oleh skrip agar reproducible.
