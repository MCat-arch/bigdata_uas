# Perbandingan Model: Baseline vs Dua Tahap (test)

Test: 3,873 baris; dievaluasi sekali per model, tanpa fitting ulang.

## Keseluruhan

| metrik | baseline | dua tahap | selisih |
| --- | --- | --- | --- |
| MAE | 294,691 | 286,455 | +8,235 (+2.79%) |
| RMSE | 984,221 | 917,717 | +66,505 |
| R2 | 0.5774 | 0.6326 | +0.0552 |
| MAPE | 0.3778 | 0.3716 | -0.0062 |
| median AE | 133,237 | 130,801 | +2,436 |

## MAE per segmen harga

| segmen | n | baseline MAE | dua tahap MAE | selisih |
| --- | --- | --- | --- | --- |
| 1_<500k | 321 | 398,379 | 396,148 | +2,231 |
| 2_500k-2M | 3246 | 171,200 | 166,765 | +4,435 |
| 3_2M-5M | 251 | 865,685 | 845,635 | +20,050 |
| 4_>=5M | 55 | 4,371,888 | 4,158,277 | +213,610 |

## MAE per borough

| borough | n | baseline MAE | dua tahap MAE | selisih |
| --- | --- | --- | --- | --- |
| Bronx | 410 | 170,040 | 167,098 | +2,942 |
| Brooklyn | 1120 | 432,200 | 427,790 | +4,410 |
| Manhattan | 46 | 3,780,009 | 3,533,278 | +246,731 |
| Queens | 1614 | 200,254 | 192,931 | +7,323 |
| Staten Island | 683 | 132,453 | 128,676 | +3,777 |

Grafik: `results/figures/two_stage_vs_baseline.png`
