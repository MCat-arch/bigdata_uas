"""Evaluasi final: reload model, metrik per borough, grafik.

Dijalankan: python src/evaluation/evaluate.py --mode reports
Output:
  - data/output/metrics/final_test_metrics.json (diperbarui dengan metrik per borough)
  - results/figures/actual_vs_predicted.png
  - results/figures/residual_distribution.png
  - results/figures/error_by_borough.png
  - results/reports/evaluation_summary.md
"""
import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

# Jalankan sebagai skrip: src/ ada di sys.path agar paket core bisa diimpor.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from pyspark.ml import PipelineModel
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

from core import config as cfg
from core.config import ensure_dirs
from core.spark_session import get_spark

try:  # Python 3.12 + locale default
    plt.rcParams["font.family"] = "DejaVu Sans"
except Exception:  # noqa: BLE001
    pass


def load_predictions_pandas() -> pd.DataFrame:
    path = cfg.PREDICTIONS_DIR / "test_predictions.parquet"
    return pd.read_parquet(path)


def make_figures(pdf: pd.DataFrame) -> dict:
    y = pdf["sale_price"].to_numpy()
    yhat = pdf["prediction"].to_numpy()

    # 1. actual vs predicted
    fig, ax = plt.subplots(figsize=(7, 6))
    ax.scatter(y, yhat, s=8, alpha=0.35, edgecolors="none")
    lim = np.percentile(np.concatenate([y, yhat]), 99.5)
    ax.plot([0, lim], [0, lim], color="red", lw=1, ls="--", label="perfect prediction")
    ax.set_xlim(0, lim)
    ax.set_ylim(0, lim)
    ax.set_xlabel("Actual sale price (USD)")
    ax.set_ylabel("Predicted sale price (USD)")
    ax.set_title("Test set: actual vs predicted (axis capped at 99.5th percentile)")
    ax.legend()
    fig.tight_layout()
    fig.savefig(cfg.FIGURES_DIR / "actual_vs_predicted.png", dpi=150)
    plt.close(fig)

    # 2. residual distribution
    resid = pdf["residual"].to_numpy()
    fig, ax = plt.subplots(figsize=(7, 5))
    ax.hist(resid, bins=80, color="#4472c4")
    ax.axvline(0, color="red", lw=1)
    ax.set_xlabel("Residual = actual - prediction (USD)")
    ax.set_ylabel("Jumlah transaksi")
    ax.set_title("Distribusi residual pada test set")
    fig.tight_layout()
    fig.savefig(cfg.FIGURES_DIR / "residual_distribution.png", dpi=150)
    plt.close(fig)

    # 3. error per borough
    grp = pdf.groupby("borough_name").agg(
        mae=("abs_error", "mean"),
        rmse=("residual", lambda s: float(np.sqrt(np.mean(np.square(s))))),
        n=("abs_error", "size"),
    ).sort_values("mae", ascending=False)
    fig, ax = plt.subplots(figsize=(8, 5))
    ax.bar(grp.index, grp["mae"], color="#4472c4")
    ax.set_ylabel("MAE (USD)")
    ax.set_title("Mean absolute error per borough (test set)")
    ax.tick_params(axis="x", rotation=20)
    for i, (name, row) in enumerate(grp.iterrows()):
        ax.text(i, row["mae"], f"n={int(row['n'])}", ha="center", va="bottom", fontsize=8)
    fig.tight_layout()
    fig.savefig(cfg.FIGURES_DIR / "error_by_borough.png", dpi=150)
    plt.close(fig)

    grp.reset_index().to_csv(cfg.METRICS_DIR / "test_metrics_by_borough.csv", index=False)
    return grp.round(2).to_dict(orient="index")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", default="reports", choices=["reports"])
    ap.parse_args()
    ensure_dirs()

    spark = get_spark("NYCPropertyEvaluation")

    # ---- reload model & pipeline dari disk, prediksi beberapa baris
    model = PipelineModel.load(
        cfg.local_uri(cfg.MODELS_DIR / "final_preprocessing_pipeline")
    )
    from xgboost.spark import SparkXGBRegressorModel

    xgb = SparkXGBRegressorModel.load(cfg.local_uri(cfg.FINAL_MODEL_DIR))

    sample = (
        spark.read.parquet(
            cfg.local_uri(cfg.VALIDATED_DIR / "nyc_housing_validated.parquet")
        )
        .filter(F.col(cfg.SPLIT_COL) == "test")
        .limit(5)
    )
    reloaded = xgb.transform(model.transform(sample)).select(
        cfg.TARGET, "prediction"
    ).collect()
    reload_check = {
        "rows": len(reloaded),
        "predictions": [
            {"actual": float(r[cfg.TARGET]), "prediction": float(r["prediction"])}
            for r in reloaded
        ],
    }

    # ---- metrik
    pdf = load_predictions_pandas()
    metrics = json.loads((cfg.METRICS_DIR / "final_test_metrics.json").read_text(encoding="utf-8"))
    per_borough = make_figures(pdf)
    metrics["per_borough"] = per_borough
    metrics["reload_check"] = reload_check
    metrics["n_test"] = int(len(pdf))
    metrics["note_rmse_r2"] = (
        "RMSE dan R2 pada test sangat dipengaruhi beberapa transaksi ekstrem "
        "(harga maksimum test 46 juta USD); MAE lebih stabil sebagai ukuran tipikal."
    )
    metrics["generated_utc"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
    (cfg.METRICS_DIR / "final_test_metrics.json").write_text(
        json.dumps(metrics, indent=2), encoding="utf-8"
    )

    summary = [
        "# Evaluation Summary (test set)",
        "",
        f"Rows: {len(pdf):,}",
        "",
        "| metrik | nilai |",
        "| --- | --- |",
        *[f"| {k.upper()} | {metrics[k]:,.2f} |" for k in ("mae", "rmse", "r2", "mape") if k in metrics],
        "",
        "## Metrik per borough (test)",
        "",
        "| borough | n | MAE | RMSE |",
        "| --- | --- | --- | --- |",
        *[f"| {k} | {int(v['n'])} | {v['mae']:,.0f} | {v['rmse']:,.0f} |" for k, v in per_borough.items()],
        "",
        "## Reload check",
        f"Model dan pipeline berhasil dimuat ulang dari disk dan memprediksi "
        f"{reload_check['rows']} baris test. Contoh: "
        + "; ".join(f"actual {p['actual']:,.0f} -> pred {p['prediction']:,.0f}" for p in reload_check["predictions"][:3]),
        "",
        "## Catatan",
        f"- {metrics['note_rmse_r2']}",
        "- Test hanya dievaluasi sekali setelah parameter dibekukan.",
        "",
    ]
    (cfg.REPORTS_DIR / "evaluation_summary.md").write_text("\n".join(summary), encoding="utf-8")
    print("\n".join(summary))
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
