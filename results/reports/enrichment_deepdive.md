# Enrichment — Uji Robustness

Train 15,556; holdout 2,334; bootstrap 2.000 resample; 5-fold CV pada seluruh train.

## Holdout dan bootstrap

| varian | MAE | Δ MAE | CI 95% Δ MAE | P(varian lebih baik) |
| --- | --- | --- | --- | --- |
| base | 290,544 | — | — | — |
| bldg_class+zoning | 287,564 | +2,981 | [-2,450; +8,457] | 0.870 |
| community_board | 287,366 | +3,179 | [-1,004; +7,147] | 0.925 |
| location_all | 285,812 | +4,732 | [-807; +10,514] | 0.953 |
| bldg_class+zoning+nta | 284,049 | +6,495 | [+245; +12,978] | 0.980 |
| units_2026_snapshot_leaky | 286,091 | +4,453 | [-546; +9,263] | 0.957 |

## 5-fold CV (seluruh train)

| varian | MAE CV | Δ MAE | Δ % | median AE |
| --- | --- | --- | --- | --- |
| base | 283,169 | +0 | +0.00% | 140,229 |
| bldg_class+zoning | 279,084 | +4,085 | +1.44% | 139,722 |
| community_board | 278,864 | +4,305 | +1.52% | 139,380 |
| location_all | 277,232 | +5,937 | +2.10% | 140,192 |
| bldg_class+zoning+nta | 277,467 | +5,702 | +2.01% | 140,860 |
| units_2026_snapshot_leaky | 277,150 | +6,019 | +2.13% | 138,076 |

## MAE per segmen (holdout)

| segmen | base | bldg+zoning+nta | location_all |
| --- | --- | --- | --- |
| 1_<500k | 440,241 (n=218) | 441,642 | 437,149 |
| 2_500k-2M | 180,407 (n=1949) | 179,413 | 179,845 |
| 3_2M-5M | 852,138 (n=137) | 800,649 | 857,844 |
| 4_>=5M | 3,793,391 (n=30) | 3,577,611 | 3,458,190 |
| borough_Manhattan | 2,642,700 (n=23) | 2,625,973 | 2,433,991 |

## Importance varian bldg+zoning+nta (gain, %)

| fitur | % |
| --- | --- |
| borough_name | 41.32 |
| nta | 25.60 |
| zonedist1 | 11.26 |
| building_class_at_time_of | 9.90 |
| dist_midtown_km | 3.61 |
| dist_wall_street_km | 2.72 |
| gross_square_feet | 1.53 |
| zip_price_index_oof | 1.37 |
| numfloors | 1.14 |
| property_age | 0.88 |
| lotarea | 0.66 |
| family_type | 0.00 |

Grafik: `results/figures/enrichment_bootstrap.png`
