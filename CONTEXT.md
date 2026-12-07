# Konteks Proyek Penulisan Artikel Ilmiah

## 1. Spesifikasi & Aturan Template Artikel (Wajib Ditaati)
- **Bahasa:** Seluruh isi artikel (termasuk Judul, Abstrak, Kata Kunci, tabel, dan keterangan gambar) **WAJIB ditulis dalam Bahasa Indonesia akademik baku (EYD V & KBBI)**, meskipun file template asli berbahasa Inggris. Istilah asing/teknis (seperti *out-of-fold*, *skewness*, *random search*, *baseline*) ditulis *cetak miring (italic)*.
- **Judul:** Spesifik, padat, mencerminkan masalah (valuasi harga properti residensial NYC), metode (Apache Spark & XGBoost), dan konteks data (transaksi 2025 & PLUTO), tanpa kata pemborosan seperti *"Studi tentang..."* atau *"Implementasi..."*.
- **Abstrak:** 100–200 kata dalam satu paragraf, mencakup masalah, tujuan, metode, hasil utama (angka metrik aktual), dan kesimpulan. Hindari singkatan yang tidak dijelaskan dan jangan mencantumkan sitasi di dalam abstrak. Sertakan 5 kata kunci.
- **Format Sitasi & Daftar Pustaka:** Gaya **IEEE** menggunakan penomoran siku `[1]`, `[2]`, dst. secara berurutan. Target minimal **25 referensi** yang valid dan terverifikasi (jurnal/prosiding ilmiah, dokumentasi resmi Spark/XGBoost, dan portal NYC Open Data). Maksimal *self-citation* 20%.
- **Panjang & Layout Target:** Maksimal 12 halaman (format A4, Times New Roman 10pt, spasi tunggal). Tabel dan gambar dirujuk di dalam teks sebelum ditampilkan.

## 2. Struktur Wajib Draf Artikel
1. **Judul, Identitas Penulis, Abstrak (100–200 kata), & Kata Kunci (5 kata)**
2. **1. Pendahuluan:** Latar belakang valuasi properti NYC dan tantangan *big data*/distribusi harga miring (*skewed*), rumusan masalah, tinjauan penelitian terkait (termasuk perbandingan dengan studi Ames [Sharma et al., 2024], Vienna [Kmen et al., 2024], Lisbon [Neves et al., 2024], dan Wuxi), serta kebaruan dan tujuan penelitian.
3. **2. Metode Penelitian:**
   - Sumber dataset (NYC Property Sales 2025 & PLUTO 26v2) dan akuisisi data.
   - Arsitektur HDFS dan pemrosesan terdistribusi Apache Spark (`local[*]`, Spark ML Pipeline).
   - Pembersihan data, integrasi relasional berbasis BBL, dan *feature engineering* anti-leakage (*OOF ZIP price index*, jarak Haversine, `property_age`, serta protokol *GroupShuffleSplit*).
   - Pemodelan `SparkXGBRegressor` (strategi tuning *candidate screening* -> *random search* -> model *baseline* satu tahap vs *two-stage* classifier + regressor).
   - Rancangan eksperimen evaluasi (MAE, RMSE, R², MAPE, Median AE), uji ablasi *ZIP price index*, dan eksperimen skalabilitas ukuran data (25%, 50%, 75%, 100%) & runtime.
4. **3. Hasil dan Pembahasan:**
   - Karakteristik dataset hasil pembersihan & integrasi (19.429 baris, *match rate* 99,75%) serta temuan EDA (skewness 11,149, disparitas antar-borough, multikolinearitas).
   - Hasil tuning dan evaluasi model pada *test set* (perbandingan *baseline* MAE $294.691 / R² 0,5774 vs *two-stage* MAE $286.455 / R² 0,6326).
   - Hasil eksperimen *ZIP price index* dan eksperimen skala data & runtime Spark.
   - Interpretasi mendalam dan analisis error (dampak transaksi ekstrem $46 juta di Manhattan dan keterbatasan fitur kualitas interior).
5. **4. Kesimpulan:** Jawaban atas tujuan penelitian, kontribusi utama, keterbatasan metodologi (snapshot PLUTO 2026, mode lokal 4-core, absennya atribut interior), dan saran pengembangan selanjutnya.
6. **Bagian Tambahan Wajib Template:** Ucapan Terima Kasih (*Acknowledgements*), Konflik Kepentingan (*Conflict of Interest*), Ketersediaan Data (*Data Availability*), Kontribusi Penulis (*Author Contributions* format CRediT), dan **Daftar Pustaka** (gaya IEEE, minimal 25 referensi).

## 3. Sumber Data Faktual di Workspace (Dilarang Mengarang Angka)
Agen wajib mengambil seluruh angka dan fakta hanya dari file berikut:
- **Tahap 1–3:** `docs/fase_1_3_summary.md`
- **Tahap 4–6:** `README.md`, `results/reports/technical_report.md`, `results/reports/input_validation.md`, `results/reports/preprocessing_report.md`, `results/reports/model_comparison.md`, `results/reports/two_stage_validation.md`, `results/reports/two_stage_evaluation.md`, `results/reports/zip_index_experiment.md`, `results/reports/dataset_size_experiment.md`, `docs/experiment_protocol.md`, `docs/literature_review.md`.

## 4. Pembagian Tugas 3 Skill Aktif (Jalankan Berurutan)
1. **`research-paper` (Tahap 1):** Menyusun kerangka rinci artikel sesuai struktur di atas, memetakan seluruh fakta dari laporan proyek, dan melengkapi daftar minimal 25 referensi ilmiah/teknis berformat IEEE yang valid dan terverifikasi DOI-nya.
2. **`bahasa-skills` (`bahasa-peneliti`) (Tahap 2):** Menulis draf lengkap artikel dalam Bahasa Indonesia akademik baku (EYD V, KBBI, kalimat pasif objektif, sitasi IEEE `[1]`), mengecek batas 100–200 kata abstrak, dan menjalankan audit validasi teks.
3. **`humanizer-indonesia` (Tahap 3):** Menyunting draf agar mengalir alami seperti tulisan peneliti manusia dan bebas klise AI, **dengan syarat ketat:** tetap mempertahankan ragam ilmiah baku EYD V, tidak mengubah satu pun angka/metrik, dan menjaga keutuhan sitasi IEEE `[1]`.
