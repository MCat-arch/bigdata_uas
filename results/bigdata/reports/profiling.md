# Profiling Data (Spark, sumber HDFS)

- Property Sales: **84,693 baris**, 30 kolom; duplikat baris penuh 0.
- PLUTO: **858,312 baris**, 26 kolom proyeksi; duplikat baris penuh 0.
- BBL Property Sales: 51,255 unik dari 84,693 baris (31,367 BBL berulang karena properti bisa terjual >1 kali).
- BBL PLUTO: 858,312 unik dari 858,312 baris.

## Nilai gagal dikonversi (kolom numerik)

| dataset | kolom | non-null | gagal cast |
|---|---|---|---|
| sales | land_square_feet | 46,335 | 45,831 |
| sales | gross_square_feet | 46,337 | 42,738 |
| pluto | lotarea | 857,633 | 845,032 |
| pluto | bldgarea | 857,981 | 787,957 |
| pluto | resarea | 812,040 | 721,334 |
| pluto | numbldgs | 857,635 | 1 |
| pluto | unitsres | 857,904 | 91 |
| pluto | unitstotal | 857,905 | 105 |
| pluto | lotfront | 857,633 | 467 |
| pluto | lotdepth | 857,633 | 577 |
| pluto | bldgfront | 857,633 | 32 |
| pluto | bldgdepth | 857,633 | 31 |
| pluto | yearalter1 | 858,002 | 107,938 |
| pluto | yearalter2 | 858,002 | 16,957 |

Kolom tanpa baris di atas berarti seluruh nilai non-null berhasil dikonversi.