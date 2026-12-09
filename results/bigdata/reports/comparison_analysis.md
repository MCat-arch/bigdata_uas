# Analisis Perbandingan Output Big Data vs `data/clean`

Dibuat dari eksekusi aktual pipeline HDFS + Spark 3.5.3.
Sumber angka: `results/bigdata/logs/pipeline_run.json`,
`results/bigdata/reports/discrepancy_report.json`,
`results/bigdata/reports/eda_metrics.json`.

## Ringkasan status

| Dataset | Baris referensi | Baris pipeline | Sel berbeda | Status |
|---|---|---|---|---|
| `sales_clean` | 19.429 | 19.429 | 0 | IDENTIK |
| `pluto_clean` | 858.312 | 858.312 | 0 | IDENTIK |
| `sales_pluto_merged` | 19.429 | 19.429 | 0 | IDENTIK |
| `nyc_housing_model_ready` | 19.429 | 19.429 | 13.953 | 10 dari 11 kolom identik; hanya `zip_price_index_oof` berbeda |

Cakupan kecocokan: 3 dari 4 dataset identik penuh; dataset model-ready
identik pada 10 kolom dan pada pembagian train/test.

## Temuan 1 — Cacat parsing angka PLUTO di referensi

Di `data/raw/pluto_26v2_raw.csv`, banyak nilai numerik memakai pemisah ribuan
(contoh `4,000`, `1,836`). ETL referensi memakai `pd.to_numeric` tanpa
menghapus koma, sehingga nilai tersebut menjadi null:

- `lotarea` referensi: 98,57% null
- `bldgarea` referensi: 96,63% null
- `resarea` referensi: 89,43% null

Pipeline Big Data mereproduksi perilaku ini sengaja agar `pluto_clean`
identik dengan `data/clean`. Dampaknya tidak sampai ke dataset model karena
`lotarea`/`bldgarea`/`yearbuilt` diisi dari kolom Sales saat join.
Rekomendasi: perbaiki parser (hapus koma sebelum cast) bila ingin
memanfaatkan data PLUTO yang sebenarnya; perlu persetujuan karena akan
mengubah dataset kandidat dan model.

## Temuan 2 — Label sumber kolom di referensi

Kolom `lotarea_src`, `bldgarea_src`, `yearbuilt_src` di referensi selalu
berlabel `pluto` bila nilai akhir terisi, termasuk saat nilainya berasal dari
fallback Sales. Pipeline mereproduksi konvensi ini agar `merged` identik.
Artinya label ini bukan penanda sumber yang dapat dipercaya.

## Temuan 3 — Escape CSV kutip ganda

Dua alamat PLUTO berisi tanda kutip ganda (`312 ST. MARY"S AVENUE`).
Spark membaca CSV dengan opsi `escape '"'` dan menulis CSV dengan
`quote/escape '"'` agar hasilnya sama dengan pembacaan pandas. Sebelum
perbaikan ini, dua sel `address` berbeda.

## Temuan 4 — Urutan baris menentukan split

Referensi memakai `sort_values("sale_date")` dengan quicksort pandas yang
tidak stabil. Urutan hasilnya bukan urutan mentah file. Pipeline mereproduksi
urutan itu (urut `row_order` mentah lalu quicksort pada `sale_date`).
Dengan urutan ini `data_split` cocok 100% (15.556 train / 3.873 test,
grup BBL 15.100 / 3.776, overlap 0).

## Temuan 5 — `zip_price_index_oof` tidak dapat direproduksi

File `data/input/nyc_housing_model_ready.csv` tidak konsisten dengan
`Notebook_04` dan `sales_pluto_merged (1).csv`:

- Menjalankan ulang kode OOF dari notebook pada `sales_pluto_merged` referensi
  menghasilkan OOF yang berbeda dari file model-ready referensi
  (hanya 28,32% baris yang sama).
- Sudah diuji varian: GroupKFold 4/5/10 fold, KFold, GroupKFold dengan
  shuffle dan beberapa seed, fold atas seluruh data, serta grup ZIP/borough.
  Tidak ada yang mereproduksi nilai referensi.
- Perbedaan nilai OOF: median 0, simpangan baku 3,17 poin, rentang -41,05
  sampai +42,66. Nilai unik: 499 di referensi vs 498 di pipeline.

Kesimpulan: artefak OOF referensi dibuat dengan versi/prosedur yang tidak
terdokumentasi. Pipeline memakai skema OOF yang tertulis di notebook
(GroupKFold 5 lipatan berbasis BBL, bebas kebocoran). Semua kolom lain dan
split train/test identik, sehingga perbedaan ini tidak memengaruhi
kebocoran data, hanya nilai fitur lokasi.

## Catatan model

Model XGBoost dan hasil yang sudah ada tidak diubah. Dataset Big Data
disimpan sebagai kandidat (`data/processed/model_ready_candidate`) sampai
pengguna menyetujui penggunaannya, termasuk keputusan soal OOF dan parsing
PLUTO di atas.
