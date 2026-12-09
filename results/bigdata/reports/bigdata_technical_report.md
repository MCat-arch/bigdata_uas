# Laporan Teknis Pipeline Big Data

NYC Property XGBoost — HDFS pseudo-distributed + Apache Spark 3.5.3.
Implementasi mengikuti `IMPLEMENTATION_PLAN_BIGDATA.md` tahap 0–4 dan integrasi tahap 5.

## 1. Lingkungan dan sumber

| komponen | nilai |
|---|---|
| Spark | 3.5.3 |
| Master | local[*] |
| HDFS | hdfs://localhost:9000 |
| Hadoop | 3.4.1 |
| Java | OpenJDK 17 |
| Durasi total | 1604.06 detik |

| file | baris | kolom | sha256 |
|---|---|---|---|
| property_sales_2025_raw.csv | 84693 | 29 | 6e7c1b73acc0cabe… |
| pluto_26v2_raw.csv | 858312 | 26 | 4b31ee7acbe5e4bd… |

## 2. Pembersihan Property Sales

| tahap | dihapus | sisa |
|---|---|---|
| Data mentah Property Sales | 0 | 84693 |
| Filter tanggal 1 Jan - 31 Des 2025 | 0 | 84693 |
| Filter kategori 1/2/3 family | 46198 | 38495 |
| Hapus harga kosong / <= 0 / < 10,000 | 19066 | 19429 |
| Hapus BBL tidak valid | 0 | 19429 |
| Hapus transaksi duplikat | 0 | 19429 |

- Tanggal tidak terbaca: 0.
- Harga kosong: 0; nol/negatif: 17848; di bawah ambang: 1218.
- Outlier log-IQR: **1,069** baris ditandai, rentang wajar 282,981–3,047,905 USD.
- BBL bentukan vs bawaan berbeda: 64; memakai BBL bawaan: 2.
- Duplikat transaksi dihapus: 0.
- Tahun bangun tidak masuk akal → null: 0.

### PLUTO

- Baris bersih: **858,312** dari 858,312.
- BBL invalid: 0; BBL ganda: 0 baris (0 BBL unik).
- `yearbuilt` tidak masuk akal → null: 4.

## 3. Integrasi BBL

- Transaksi: 19,429; cocok: **19,381**; tidak cocok: 48; match rate **99.75%**.
- Row explosion: 0 baris.
- Missing sebelum fallback: {'lotarea': 19231, 'bldgarea': 18489, 'yearbuilt': 172, 'numfloors': 206}
- Terisi dari Sales: lotarea 19,155, bldgarea 18,379, yearbuilt 161.
- Missing akhir (%): {'lotarea': 0.39, 'bldgarea': 0.57, 'yearbuilt': 0.06, 'numfloors': 1.06}
- Konsistensi tahun bangun berbeda: 605/19,370; luas tanah beda >20%: 0/19,305.

## 4. Feature engineering dan split

- Baris: 19,429; train 15,556; test 3,873.
- Grup BBL train/test: 15,100/3,776; overlap: 0.
- ZIP index null: 0; nilai unik: 498; jarak null: 0.

## 5. Validasi terhadap referensi

| dataset | status | baris_ref | baris_pipeline | sel_beda |
|---|---|---|---|---|
| sales_clean | IDENTIK | 19429 | 19429 | 0 |
| pluto_clean | IDENTIK | 858312 | 858312 | 0 |
| merged | IDENTIK | 19429 | 19429 | 0 |
| model_ready | BERBEDA | 19429 | 19429 | 13953 |

Rincian kolom dan contoh sel yang berbeda: `discrepancy_report.md`.
Analisis penyebab dan temuan referensi: `comparison_analysis.md`.
Pada `model_ready`, 10 dari 11 kolom dan `data_split` identik; yang berbeda
hanya `zip_price_index_oof` karena artefak OOF referensi tidak konsisten
dengan notebook dan `sales_pluto_merged` referensi.

## 6. EDA

- Baris EDA: 19,429; skewness harga 11.149.
- Outlier log-IQR: 1,069; IQR linear: 1,430.
- Bangunan >=100 tahun: 7,592 (39.08%).

Spearman terhadap harga:

| fitur | spearman |
|---|---|
| assesstot | 0.7476 |
| assessland | 0.5751 |
| gross_square_feet | 0.5475 |
| unitstotal | 0.3111 |
| unitsres | 0.2985 |
| numfloors | 0.2339 |
| lotarea | 0.075 |
| yearbuilt | -0.1275 |

Eta-squared:

| fitur | eta_squared |
|---|---|
| nta | 0.3781 |
| zonedist1 | 0.2139 |
| borough_code | 0.1786 |
| bldgclass | 0.1724 |
| family_type | 0.0523 |

VIF:

| feature | vif | n_complete |
|---|---|---|
| lotarea | 1.133 | 19131 |
| gross_square_feet | 1.578 | 19131 |
| yearbuilt | 1.029 | 19131 |
| numfloors | 1.429 | 19131 |
| unitsres | 55.97 | 19131 |
| unitstotal | 57.208 | 19131 |

## 7. Kesimpulan

- Pipeline HDFS-Spark mereproduksi ETL referensi; status per dataset ada di bagian 5.
- Model XGBoost yang sudah ada tidak diubah; dataset baru disimpan sebagai kandidat sampai
  perbedaan (bila ada) disetujui.
- Seluruh angka berasal dari log eksekusi aktual, bukan estimasi.
- Batasan: satu DataNode (replikasi 1), Spark local mode; bukan bukti skalabilitas cluster.
