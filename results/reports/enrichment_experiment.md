# Uji Fitur Enrichment dari Data Mentah

Generated (UTC): 2026-12-07T06:07:20+00:00

Train-core 13,222 baris; validation 2,334 baris (holdout 15%, seed 42). Baseline 9 fitur model saat ini. Semua varian memakai preprocessing dan parameter XGBoost yang sama; test tidak disentuh.

## Hasil (validation)

| varian | fitur tambahan | jumlah fitur | MAE | Δ MAE | Δ % | median AE | R2 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| bldg_class+zoning+nta | building_class_at_time_of, zonedist1, nta | 187 | 284,049 | +6,495 | +2.24% | 146,237 | 0.6110 |
| location_all | nta, community_board, council_district | 238 | 285,812 | +4,732 | +1.63% | 144,784 | 0.6089 |
| units_2026_snapshot_leaky | residential_units, total_units | 15 | 286,091 | +4,453 | +1.53% | 140,507 | 0.5824 |
| community_board | community_board | 64 | 287,366 | +3,179 | +1.09% | 144,110 | 0.5966 |
| bldg_class+zoning | building_class_at_time_of, zonedist1 | 58 | 287,564 | +2,981 | +1.03% | 145,075 | 0.5943 |
| nta | nta | 142 | 288,286 | +2,258 | +0.78% | 148,023 | 0.5998 |
| council_district | council_district | 58 | 288,532 | +2,012 | +0.69% | 141,510 | 0.5881 |
| bldg_class_at_sale | building_class_at_time_of | 30 | 289,055 | +1,489 | +0.51% | 142,651 | 0.5870 |
| zoning | zonedist1 | 41 | 289,854 | +690 | +0.24% | 146,118 | 0.5912 |
| base | — | 13 | 290,544 | +0 | +0.00% | 143,482 | 0.5819 |
| physical_pluto | bldgfront, bldgdepth, lotfront, lotdepth, numbldgs | 18 | 291,325 | -781 | -0.27% | 143,530 | 0.5769 |

Baseline MAE: **290,544**; median AE 143,482.

## Catatan penting
- `units_2026_snapshot_leaky` hanya diagnostik. `residential_units` dan
  `total_units` berasal dari snapshot PLUTO 2026, setelah transaksi 2025;
  angka bagusnya tidak boleh dipakai sebagai hasil model.
- `physical_pluto` (bldgfront, bldgdepth, lotfront, lotdepth, numbldgs) juga
  berasal dari snapshot 2026; hasilnya perlu dibaca dengan risiko waktu yang sama.
- `bldg_class_at_sale` memakai `building_class_at_time_of`, tercatat saat transaksi.
- Satu holdout 15% berarti selisih di bawah sekitar 1% masih dalam noise.
