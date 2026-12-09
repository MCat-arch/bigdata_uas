"""Uji incremental fitur enrichment dari data mentah di validation.

Data mentah: sales_pluto_merged.csv (61 kolom). Dataset model siap pakai hanya
memuat 11 kolom, sehingga fitur kandidat harus diambil dari file mentah.

Protokol:
  - baris mentah dan baris model-ready dicocokkan per posisi (sudah diverifikasi
    identik: harga dan data_split);
  - train = data_split == "train", lalu holdout 15% (seed 42) sebagai validation;
  - baseline = 9 fitur model saat ini;
  - setiap varian menambah satu kelompok fitur;
  - semua varian memakai preprocessing dan parameter XGBoost yang sama;
  - test tidak disentuh.

Output:
  data/output/experiment_results/enrichment_holdout.csv
  results/reports/enrichment_experiment.json
  results/reports/enrichment_experiment.md
  results/figures/enrichment_delta.png
"""
import argparse
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

# Jalankan sebagai skrip: src/ ada di sys.path agar paket core bisa diimpor.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import numpy as np
import pandas as pd
from sklearn.metrics import mean_absolute_error, mean_squared_error, r2_score
from sklearn.model_selection import train_test_split
from xgboost import XGBRegressor

from core import config as cfg
from core.config import ensure_dirs

RAW_CSV = cfg.PROCESSED_MERGED / "sales_pluto_merged.csv"

BASE_NUM = [
    "gross_square_feet",
    "numfloors",
    "property_age",
    "lotarea",
    "zip_price_index_oof",
    "dist_midtown_km",
    "dist_wall_street_km",
    "family_type",
]
BASE_CAT = ["borough_name"]

SPECS = {
    "base": ([], []),
    "bldg_class_at_sale": ([], ["building_class_at_time_of"]),
    "zoning": ([], ["zonedist1"]),
    "bldg_class+zoning": (
        [],
        ["building_class_at_time_of", "zonedist1"],
    ),
    "nta": ([], ["nta"]),
    "community_board": ([], ["community_board"]),
    "council_district": ([], ["council_district"]),
    "location_all": ([], ["nta", "community_board", "council_district"]),
    "bldg_class+zoning+nta": (
        [],
        ["building_class_at_time_of", "zonedist1", "nta"],
    ),
    "physical_pluto": (
        ["bldgfront", "bldgdepth", "lotfront", "lotdepth", "numbldgs"],
        [],
    ),
    "units_2026_snapshot_leaky": (
        ["residential_units", "total_units"],
        [],
    ),
}

PARAMS = dict(
    n_estimators=363,
    max_depth=9,
    learning_rate=0.0151,
    min_child_weight=11,
    subsample=0.798,
    colsample_bytree=0.532,
    gamma=0.191,
    reg_alpha=2.988,
    reg_lambda=2.881,
)

RARE_MIN = 30


def load_aligned() -> pd.DataFrame:
    """Gabungkan data mentah dan model-ready, verifikasi kesesuaian baris."""
    raw = pd.read_csv(RAW_CSV, low_memory=False)
    model = pd.read_csv(cfg.INPUT_CSV)
    if len(raw) != len(model):
        raise SystemExit("Jumlah baris mentah dan model-ready berbeda.")
    if not np.allclose(raw["sale_price"].to_numpy(), model["sale_price"].to_numpy()):
        raise SystemExit("Harga tidak sejajar; asumsi posisi tidak valid.")

    # Data split direproduksi dari BBL (GroupShuffleSplit, seed 42).
    from sklearn.model_selection import GroupShuffleSplit

    work = raw.copy().reset_index(drop=True)
    work["sale_price"] = pd.to_numeric(work["sale_price"], errors="coerce")
    work = work[work["sale_price"] > 0].reset_index(drop=True)
    groups = work["bbl"].astype("string")
    groups.loc[groups.isna()] = [
        f"missing_bbl_row_{i}" for i in work.index[groups.isna()]
    ]
    splitter = GroupShuffleSplit(n_splits=1, test_size=0.20, random_state=42)
    _, test_pos = next(splitter.split(work, groups=groups))
    recon = np.array(["train"] * len(work), dtype=object)
    recon[test_pos] = "test"
    if not (recon == model["data_split"].to_numpy()).all():
        raise SystemExit("Split BBL tidak dapat direproduksi; analisis dihentikan.")

    out = raw.copy()
    for col in model.columns:
        if col not in out.columns:
            out[col] = model[col]
    out["data_split"] = model["data_split"].to_numpy()
    out["family_type"] = pd.to_numeric(model["family_type"], errors="coerce")
    return out


def build_matrix(fit_df, apply_df, extra_num, extra_cat):
    num = BASE_NUM + list(extra_num)
    cats = BASE_CAT + list(extra_cat)

    med = fit_df[num].median()
    x_fit = fit_df[num].fillna(med).to_numpy(dtype=float)
    x_app = apply_df[num].fillna(med).to_numpy(dtype=float)

    blocks_fit = [x_fit]
    blocks_app = [x_app]
    names = list(num)

    for col in cats:
        fit_s = fit_df[col].astype("string").fillna("MISSING")
        app_s = apply_df[col].astype("string").fillna("MISSING")
        counts = fit_s.value_counts()
        rare = counts[counts < RARE_MIN].index
        fit_s = fit_s.where(~fit_s.isin(rare), "RARE")
        app_s = app_s.where(app_s.isin(set(fit_s.unique())), "RARE")
        d_fit = pd.get_dummies(fit_s, prefix=col, dtype=np.int8)
        d_app = pd.get_dummies(app_s, prefix=col, dtype=np.int8).reindex(
            columns=d_fit.columns, fill_value=0
        )
        blocks_fit.append(d_fit.to_numpy(dtype=np.int8))
        blocks_app.append(d_app.to_numpy(dtype=np.int8))
        names.extend(d_fit.columns.tolist())

    return (
        np.hstack(blocks_fit),
        np.hstack(blocks_app),
        len(names),
        names,
    )


def score(y, p) -> dict:
    e = p - y
    return {
        "mae": float(mean_absolute_error(y, p)),
        "rmse": float(np.sqrt(mean_squared_error(y, p))),
        "r2": float(r2_score(y, p)),
        "mape": float((np.abs(e) / y).mean()),
        "median_ae": float(np.median(np.abs(e))),
    }


def run_holdout(df: pd.DataFrame) -> dict:
    train = df[df["data_split"] == "train"].reset_index(drop=True)
    core, valid = train_test_split(train, test_size=0.15, random_state=42)
    core = core.reset_index(drop=True)
    valid = valid.reset_index(drop=True)
    y_core = core["sale_price"].to_numpy()
    y_valid = valid["sale_price"].to_numpy()

    rows = []
    for name, (extra_num, extra_cat) in SPECS.items():
        X_core, X_valid, n_features, _ = build_matrix(
            core, valid, extra_num, extra_cat
        )
        model = XGBRegressor(
            **PARAMS,
            objective="reg:squarederror",
            tree_method="hist",
            n_jobs=4,
            random_state=42,
        )
        t0 = time.time()
        model.fit(X_core, y_core)
        seconds = round(time.time() - t0, 2)
        p_valid = np.clip(model.predict(X_valid), 0, None)
        p_core = np.clip(model.predict(X_core), 0, None)
        m = score(y_valid, p_valid)
        mt = score(y_core, p_core)
        rows.append(
            {
                "variant": name,
                "extra_numeric": extra_num,
                "extra_categorical": extra_cat,
                "n_features": n_features,
                "fit_seconds": seconds,
                "val_mae": m["mae"],
                "val_rmse": m["rmse"],
                "val_r2": m["r2"],
                "val_mape": m["mape"],
                "val_median_ae": m["median_ae"],
                "train_mae": mt["mae"],
                "gap_mae": mt["mae"] - m["mae"],
            }
        )
        print(
            f"{name:30s} MAE {m['mae']:>10,.0f} | R2 {m['r2']:.4f} | "
            f"median {m['median_ae']:>9,.0f} | {n_features:>3} fitur | {seconds:5.1f}s",
            flush=True,
        )

    base = next(r for r in rows if r["variant"] == "base")
    for r in rows:
        r["delta_mae"] = base["val_mae"] - r["val_mae"]
        r["delta_pct"] = r["delta_mae"] / base["val_mae"] * 100
        r["delta_median"] = base["val_median_ae"] - r["val_median_ae"]

    rows_sorted = sorted(rows, key=lambda r: r["val_mae"])
    return {
        "generated_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "split": "train holdup 85/15, seed 42 (bukan split Spark; identik untuk semua varian)",
        "n_train": int(len(core)),
        "n_validation": int(len(valid)),
        "params": PARAMS,
        "rare_min_count": RARE_MIN,
        "baseline_mae": base["val_mae"],
        "results": rows,
        "best": rows_sorted[0]["variant"],
    }


def write_report(result: dict) -> None:
    base = next(r for r in result["results"] if r["variant"] == "base")
    rows = sorted(result["results"], key=lambda r: r["val_mae"])
    lines = [
        "# Uji Fitur Enrichment dari Data Mentah",
        "",
        f"Generated (UTC): {result['generated_utc']}",
        "",
        f"Train-core {result['n_train']:,} baris; validation {result['n_validation']:,} baris "
        "(holdout 15%, seed 42). Baseline 9 fitur model saat ini. "
        "Semua varian memakai preprocessing dan parameter XGBoost yang sama; test tidak disentuh.",
        "",
        "## Hasil (validation)",
        "",
        "| varian | fitur tambahan | jumlah fitur | MAE | Δ MAE | Δ % | median AE | R2 |",
        "| --- | --- | --- | --- | --- | --- | --- | --- |",
    ]
    for r in rows:
        extra = ", ".join(r["extra_numeric"] + r["extra_categorical"]) or "—"
        lines.append(
            f"| {r['variant']} | {extra} | {r['n_features']} | {r['val_mae']:,.0f} | "
            f"{r['delta_mae']:+,.0f} | {r['delta_pct']:+.2f}% | "
            f"{r['val_median_ae']:,.0f} | {r['val_r2']:.4f} |"
        )
    lines += [
        "",
        f"Baseline MAE: **{base['val_mae']:,.0f}**; median AE {base['val_median_ae']:,.0f}.",
        "",
        "## Catatan penting",
        "- `units_2026_snapshot_leaky` hanya diagnostik. `residential_units` dan",
        "  `total_units` berasal dari snapshot PLUTO 2026, setelah transaksi 2025;",
        "  angka bagusnya tidak boleh dipakai sebagai hasil model.",
        "- `physical_pluto` (bldgfront, bldgdepth, lotfront, lotdepth, numbldgs) juga",
        "  berasal dari snapshot 2026; hasilnya perlu dibaca dengan risiko waktu yang sama.",
        "- `bldg_class_at_sale` memakai `building_class_at_time_of`, tercatat saat transaksi.",
        "- Satu holdout 15% berarti selisih di bawah sekitar 1% masih dalam noise.",
        "",
    ]
    (cfg.REPORTS_DIR / "enrichment_experiment.md").write_text(
        "\n".join(lines), encoding="utf-8"
    )
    print("\n".join(lines))


def make_figure(result: dict) -> None:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    rows = [r for r in result["results"] if r["variant"] != "base"]
    rows = sorted(rows, key=lambda r: r["delta_pct"])
    labels = [r["variant"] for r in rows]
    vals = [r["delta_pct"] for r in rows]
    colors = ["#4472c4" if v > 0 else "#c00000" for v in vals]
    fig, ax = plt.subplots(figsize=(9, 6))
    ax.barh(range(len(rows)), vals, color=colors)
    ax.set_yticks(range(len(rows)))
    ax.set_yticklabels(labels)
    ax.axvline(0, color="black", lw=1)
    ax.set_xlabel("Perubahan MAE validation vs baseline (%) — positif = lebih baik")
    ax.set_title("Uji fitur enrichment (holdout 15%)")
    fig.tight_layout()
    fig.savefig(cfg.FIGURES_DIR / "enrichment_delta.png", dpi=150)
    plt.close(fig)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", default="holdout", choices=["holdout"])
    ap.parse_args()
    ensure_dirs()
    df = load_aligned()
    result = run_holdout(df)
    (cfg.REPORTS_DIR / "enrichment_experiment.json").write_text(
        json.dumps(result, indent=2), encoding="utf-8"
    )
    pd.DataFrame(result["results"]).to_csv(
        cfg.EXPERIMENT_DIR / "enrichment_holdout.csv", index=False
    )
    write_report(result)
    make_figure(result)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
