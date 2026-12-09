# `src/diagnostics/` — Diagnostik Lingkungan

Berisi pemeriksaan cepat bahwa lingkungan Spark/XGBoost berjalan dan pencatatan
versi software aktual. Tidak mengubah data maupun model.

---

## `smoke_test.py`

**Input:**
- `core/config.py` (`LOGS_DIR`, `ensure_dirs`)
- `core/spark_session.py` (`get_spark`, `spark_config_report`)
- Tidak membaca dataset proyek; memakai DataFrame sintetis 200 baris.

**Proses:**
- Membuat `SparkSession` dan mencatat versi Spark, master, parallelism,
  shuffle partition, dan driver memory.
- Membuat DataFrame sintetis, merakit kolom `features` dengan `VectorAssembler`,
  lalu mengimpor `SparkXGBRegressor`.
- Melakukan mini-fit 10 estimator/kedalaman 3 dan prediksi untuk memastikan
  jalur Spark ML + XGBoost berfungsi.
- Menyimpan seluruh log ke file dan stdout.

**Output:**
- `results/logs/smoke_test.log`

```bash
python src/diagnostics/smoke_test.py
```

---

## `environment_report.py`

**Input:**
- Paket Python yang terpasang (`pyspark`, `xgboost`, `pandas`, `numpy`,
  `pyarrow`, `scikit-learn`, `psutil`)
- `core/config.py` (`PROJECT_ROOT`, `REPORTS_DIR`, `ensure_dirs`)

**Proses:**
- Mendeteksi apakah berjalan di dalam Docker (`/.dockerenv` atau `NYC_DOCKER=1`)
  dan menyusun catatan runtime yang sesuai (Docker Linux atau host).
- Mencatat OS, kernel, CPU logical, RAM, dan ruang disk bebas pada `PROJECT_ROOT`.
- Mencatat versi Python, Java, dan seluruh pustaka utama.
- Menulis laporan teks dan JSON.

**Output:**
- `results/reports/environment_report.txt`
- `results/reports/environment_report.json`

```bash
python src/diagnostics/environment_report.py
```

> Laporan menegaskan bahwa Spark berjalan dalam `local[*]`; ini bukan bukti
> skalabilitas cluster multi-node.
