"""Bandingkan model baseline satu tahap dengan model dua tahap pada test set.

Input : data/output/predictions/test_predictions.parquet
        data/output/predictions/two_stage_test_predictions.parquet
Output: data/output/metrics/model_comparison.json
        results/reports/model_comparison.md
        results/figures/two_stage_vs_baseline.png

Tidak melatih ulang apa pun; hanya membaca prediksi yang sudah tersimpan.
"""
import json
import sys
from pathlib import Path

# Jalankan sebagai skrip: src/ ada di sys.path agar paket core bisa diimpor.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

from core import config as cfg
from core.config import ensure_dirs

BANDS = ["1_<500k", "2_500k-2M", "3_2M-5M", "4_>=5M"]


def band_of(y: pd.Series) -> pd.Series:
    return pd.cut(
        y,
        bins=[-np.inf, 500_000, 2_000_000, 5_000_000, np.inf],
        labels=BANDS,
        right=False,
    ).astype(str)


def score(y: np.ndarray, p: np.ndarray) -> dict:
    e = p - y
    return {
        "mae": float(np.abs(e).mean()),
        "rmse": float(np.sqrt((e ** 2).mean())),
        "r2": float(1 - (e ** 2).sum() / ((y - y.mean()) ** 2).sum()),
        "mape": float((np.abs(e) / y).mean()),
        "median_ae": float(np.median(np.abs(e))),
    }


def main() -> int:
    ensure_dirs()
    base = pd.read_parquet(cfg.PREDICTIONS_DIR / "test_predictions.parquet")
    two = pd.read_parquet(cfg.PREDICTIONS_DIR / "two_stage_test_predictions.parquet")

    y = base["sale_price"].to_numpy()
    if not np.allclose(y, two["sale_price"].to_numpy()):
        raise SystemExit("Urutan baris test berbeda antara dua file prediksi.")

    base["price_band"] = band_of(base["sale_price"])
    two["price_band"] = two["price_band"].astype(str)

    base_m, two_m = score(y, base["prediction"].to_numpy()), score(
        y, two["prediction"].to_numpy()
    )

    bands = {}
    for band in BANDS:
        mb = base["price_band"] == band
        mt = two["price_band"] == band
        yb = base.loc[mb, "sale_price"].to_numpy()
        bands[band] = {
            "n": int(mb.sum()),
            "baseline_mae": float(
                base.loc[mb, "abs_error"].mean()
            ),
            "two_stage_mae": float(two.loc[mt, "abs_error"].mean()),
            "baseline_median_ae": float(
                base.loc[mb, "abs_error"].median()
            ),
            "two_stage_median_ae": float(two.loc[mt, "abs_error"].median()),
            "n_check_equal": int(mb.sum()) == int(mt.sum()),
        }

    boroughs = {}
    for b in sorted(base["borough_name"].unique()):
        mb = base["borough_name"] == b
        mt = two["borough_name"] == b
        boroughs[b] = {
            "n": int(mb.sum()),
            "baseline_mae": float(base.loc[mb, "abs_error"].mean()),
            "two_stage_mae": float(two.loc[mt, "abs_error"].mean()),
        }

    result = {
        "n_test": int(len(base)),
        "baseline": base_m,
        "two_stage": two_m,
        "delta_mae": base_m["mae"] - two_m["mae"],
        "delta_pct": (base_m["mae"] - two_m["mae"]) / base_m["mae"] * 100,
        "delta_rmse": base_m["rmse"] - two_m["rmse"],
        "delta_r2": two_m["r2"] - base_m["r2"],
        "delta_median_ae": base_m["median_ae"] - two_m["median_ae"],
        "by_band": bands,
        "by_borough": boroughs,
    }
    (cfg.METRICS_DIR / "model_comparison.json").write_text(
        json.dumps(result, indent=2), encoding="utf-8"
    )

    fig, ax = plt.subplots(figsize=(8.5, 5))
    x = np.arange(len(BANDS))
    w = 0.38
    bvals = [bands[k]["baseline_mae"] for k in BANDS]
    tvals = [bands[k]["two_stage_mae"] for k in BANDS]
    ax.bar(x - w / 2, bvals, w, label="baseline (satu tahap)", color="#8faadc")
    ax.bar(x + w / 2, tvals, w, label="dua tahap", color="#4472c4")
    ax.set_xticks(x)
    ax.set_xticklabels([f"{k}\nn={bands[k]['n']}" for k in BANDS])
    ax.set_ylabel("MAE (USD)")
    ax.set_title("Test MAE per price band: baseline vs two-stage")
    ax.legend()
    fig.tight_layout()
    fig.savefig(cfg.FIGURES_DIR / "two_stage_vs_baseline.png", dpi=150)
    plt.close(fig)

    lines = [
        "# Perbandingan Model: Baseline vs Dua Tahap (test)",
        "",
        f"Test: {len(base):,} baris; dievaluasi sekali per model, tanpa fitting ulang.",
        "",
        "## Keseluruhan",
        "",
        "| metrik | baseline | dua tahap | selisih |",
        "| --- | --- | --- | --- |",
        f"| MAE | {base_m['mae']:,.0f} | {two_m['mae']:,.0f} | {result['delta_mae']:+,.0f} ({result['delta_pct']:+.2f}%) |",
        f"| RMSE | {base_m['rmse']:,.0f} | {two_m['rmse']:,.0f} | {result['delta_rmse']:+,.0f} |",
        f"| R2 | {base_m['r2']:.4f} | {two_m['r2']:.4f} | {result['delta_r2']:+.4f} |",
        f"| MAPE | {base_m['mape']:.4f} | {two_m['mape']:.4f} | {two_m['mape'] - base_m['mape']:+.4f} |",
        f"| median AE | {base_m['median_ae']:,.0f} | {two_m['median_ae']:,.0f} | {result['delta_median_ae']:+,.0f} |",
        "",
        "## MAE per segmen harga",
        "",
        "| segmen | n | baseline MAE | dua tahap MAE | selisih |",
        "| --- | --- | --- | --- | --- |",
        *[
            f"| {k} | {v['n']} | {v['baseline_mae']:,.0f} | {v['two_stage_mae']:,.0f} | "
            f"{v['baseline_mae'] - v['two_stage_mae']:+,.0f} |"
            for k, v in bands.items()
        ],
        "",
        "## MAE per borough",
        "",
        "| borough | n | baseline MAE | dua tahap MAE | selisih |",
        "| --- | --- | --- | --- | --- |",
        *[
            f"| {k} | {v['n']} | {v['baseline_mae']:,.0f} | {v['two_stage_mae']:,.0f} | "
            f"{v['baseline_mae'] - v['two_stage_mae']:+,.0f} |"
            for k, v in boroughs.items()
        ],
        "",
        "Grafik: `results/figures/two_stage_vs_baseline.png`",
        "",
    ]
    (cfg.REPORTS_DIR / "model_comparison.md").write_text(
        "\n".join(lines), encoding="utf-8"
    )
    print("\n".join(lines))
    return 0


if __name__ == "__main__":
    sys.exit(main())
