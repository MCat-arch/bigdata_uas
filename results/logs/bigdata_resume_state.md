# Status Lanjutan — Pipeline Big Data (final, 8 Des 2026)

Pekerjaan selesai. Dokumen ini ringkasan untuk melanjutkan bila perlu.

## Hasil validasi final
`scripts/run_bigdata_validation.py`:
- `sales_clean`: IDENTIK (0 sel beda)
- `pluto_clean`: IDENTIK (0 sel beda)
- `merged`: IDENTIK (0 sel beda)
- `model_ready`: 10 dari 11 kolom + `data_split` IDENTIK; hanya
  `zip_price_index_oof` berbeda pada 13.953 dari 19.429 baris.

Angka pipeline (`results/bigdata/logs/pipeline_run.json`):
19.429 baris; train 15.556 / test 3.873; grup BBL 15.100 / 3.776;
overlap 0; zip index unik 498 (referensi 499); durasi 1604 detik.

## Penyebab perbedaan model_ready
Referensi memakai `sort_values("sale_date")` quicksort pandas (tidak stabil)
atas urutan mentah. Urutan ini menentukan GroupShuffleSplit dan GroupKFold.
Pipeline mereproduksi urutan tersebut:
`sort_values("row_order")` lalu `sort_values("sale_date", kind="quicksort")`.
Dengan begitu `data_split` cocok 100%.

OOF referensi tetap tidak dapat direproduksi: menjalankan kode OOF notebook
pada `sales_pluto_merged` referensi menghasilkan nilai berbeda dari file
model-ready (hanya 28% baris sama). Sudah diuji GroupKFold 4/5/10, KFold,
shuffle + beberapa seed, fold atas seluruh data, grup ZIP/borough; tidak ada
yang cocok. Disimpulkan artefak OOF referensi dibuat versi/prosedur lain.

## Perbaikan yang dilakukan sesi ini
- `clean_sales._trim_all` tidak lagi mengubah `row_order` jadi string.
- `write_csv_single` memakai `quote '"'` + `escape '"'` agar tanda kutip ganda
  tidak rusak (2 alamat PLUTO).
- `ingest_profile.read_pluto` memakai `escape '"'`.
- `integrate_sales_pluto`: `pluto_matched` berbasis keberadaan BBL di PLUTO;
  label `*_src` mengikuti konvensi referensi; `row_order` dipertahankan.
- `run_pipeline`/`resume_pipeline`/`repair_outputs`: urutan quicksort dan
  regenerasi artefak dari Parquet.
- `run_eda.py`: perbaikan bug `sale_price` ganda dan `boxplot(labels=...)`
  (matplotlib baru memakai `tick_labels`).
- `pip install tabulate` di venv (dibutuhkan `to_markdown`).

## Artefak final
- `results/bigdata/reports/comparison_analysis.md` — analisis perbandingan
- `results/bigdata/reports/bigdata_technical_report.md` — laporan teknis
- `results/bigdata/reports/discrepancy_report.{json,md}`
- `results/bigdata/reports/eda_report.md`, `eda_metrics.json`
- `results/bigdata/figures/*.png` (6 grafik)
- `docs/bigdata/{hdfs_setup,data_lineage,bigdata_runbook}.md`

## Temuan referensi
- PLUTO: nilai ribuan (`4,000`) jadi null di referensi (98,57% lotarea null);
  direproduksi agar paritas. Perbaikan parser perlu persetujuan.
- Label `*_src` referensi selalu "pluto" bila nilai terisi (termasuk fallback).
- OOF model-ready referensi tidak konsisten dengan notebook/data-nya.

## Status model
Model XGBoost lama tidak diubah. Dataset Big Data masih kandidat di
`data/processed/model_ready_candidate`; penggunaan/perbaikan menunggu
persetujuan pengguna.
