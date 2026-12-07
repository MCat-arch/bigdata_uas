---
description: Menyusun artikel ilmiah lengkap Bahasa Indonesia sesuai template IJADIS menggunakan 3 skill secara bertahap
---

Baca file `CONTEXT.md` dan `docs/fase_1_3_summary.md` terlebih dahulu untuk memahami seluruh aturan template, struktur artikel, dan fakta proyek. Jalankan workflow berikut secara bertahap dan berhenti meminta persetujuan pengguna di setiap akhir tahap:

1. **Tahap 1 — Pemetaan Fakta & Referensi IEEE (`research-paper`)**:
   - Baca seluruh laporan hasil di folder `results/reports/` dan `docs/`.
   - Gunakan skill `research-paper` untuk menyusun kerangka lengkap bagian per bagian sesuai `CONTEXT.md`, mencantumkan seluruh angka metrik aktual yang akan dipakai di tiap bab, serta menyusun daftar minimal 25 referensi ilmiah (jurnal real estate ML, XGBoost, Apache Spark, Big Data) dan dokumentasi resmi dalam format sitasi IEEE (`[1]`, `[2]`, dst.) dengan DOI/URL terverifikasi.
   - Simpan ke `01_kerangka_dan_referensi.md` dan berhenti untuk review pengguna.

2. **Tahap 2 — Penulisan Draf Akademik Baku (`bahasa-peneliti`)**:
   - Baca `01_kerangka_dan_referensi.md` dan `CONTEXT.md`.
   - Gunakan skill `bahasa-peneliti` (dari `bahasa-skills`) untuk menulis naskah artikel lengkap dalam Bahasa Indonesia formal (EYD V, KBBI, istilah asing di-*italic*, kalimat pasif akademik) lengkap dengan tabel Markdown, rujukan Gambar (`results/figures/*.png`), Abstrak 100–200 kata, dan bagian CRediT/Data Availability.
   - Jalankan pemeriksaan kualitas bahasa/kata nonbaku (`periksa.py` jika tersedia).
   - Simpan ke `02_draf_artikel_akademik.md` dan berhenti untuk review pengguna.

3. **Tahap 3 — Humanisasi Naskah Ilmiah (`humanizer-indonesia`)**:
   - Baca `02_draf_artikel_akademik.md`.
   - Gunakan skill `humanizer-indonesia` untuk menghaluskan transisi antarparagraf dan menghilangkan pola kalimat kaku khas AI agar terbaca natural seperti karya ilmiah akademisi manusia.
   - **Batasan Wajib:** Pertahankan bahasa Indonesia baku EYD V, jangan ubah angka/hasil eksperimen sedikit pun, dan jangan ubah atau hapus penomoran sitasi IEEE `[1]`.
   - Simpan hasil akhir ke `03_artikel_final_siap_template.md`.
