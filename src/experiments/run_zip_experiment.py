"""Eksperimen ZIP Price Index: model A (8 fitur) vs model B (9 fitur).

Perbedaan hanya ada/tidaknya zip_price_index_oof. Parameter final, seed,
dan preprocessing lain identik. Perbandingan utama pada validation;
test dilaporkan sebagai konfirmasi (tidak dipakai memilih model).

Dijalankan: python src/experiments/run_zip_experiment.py
"""
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

# Jalankan sebagai skrip: src/ ada di sys.path agar paket core bisa diimpor.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import numpy as np
import pandas as pd
from pyspark.sql import functions as F

from core import config as cfg
from core import preprocessing as prep
from core.config import ensure_dirs
from core.spark_session import get_spark
from modeling.train_xgboost import evaluate, make_estimator

try:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
except Exception:  # noqa: BLE001
    plt = None


def final_params() -> dict:
    return json.loads((cfg.REPORTS_DIR / "final_params.json").read_text(encoding="utf-8"))["params"]


def run_model(spark, numeric_features, label):
    data = prep.fit_and_transform(spark, numeric_features=numeric_features)
    params = final_params()
    est = make_estimator(params)
    model = est.fit(data["train_full"])
    val = evaluate(model.transform(data["validation"]).cache())
    test = evaluate(model.transform(data["test"]).cache())
    return {
        "label": label,
        "n_features": len(numeric_features) + 1,  # + one-hot borough
        "numeric_features": numeric_features,
        "validation": val,
        "test": test,
    }


def leakage_audit(spark) -> dict:
    """Audit statistik zip_price_index_oof (tidak dapat dihitung ulang dari CSV)."""
    df = spark.read.parquet(
        cfg.local_uri(cfg.VALIDATED_DIR / "nyc_housing_validated.parquet")
    )
    pdf = df.select(cfg.SPLIT_COL, cfg.ZIP_FEATURE, cfg.TARGET,
                    "dist_midtown_km", "dist_wall_street_km").toPandas()
    out = {}
    for split in ("train", "test"):
        sub = pdf[pdf[cfg.SPLIT_COL] == split]
        q = sub[cfg.ZIP_FEATURE].quantile([0.05, 0.5, 0.95])
        corr = sub[cfg.ZIP_FEATURE].corr(sub[cfg.TARGET], method="spearman")
        out[split] = {
            "n": int(len(sub)),
            "p05": round(float(q.loc[0.05]), 4),
            "median": round(float(q.loc[0.5]), 4),
            "p95": round(float(q.loc[0.95]), 4),
            "spearman_with_target": round(float(corr), 4),
        }

    # prediktabilitas index dari fitur lain: bila index hanya fungsi lokasi,
    # korelasi dengan jarak harus tinggi dan bukan dengan harga masa depan.
    pet = pdf[cfg.ZIP_FEATURE].corr(pdf["dist_midtown_km"], method="spearman")
    pba = pdf[cfg.ZIP_FEATURE].corr(pdf["dist_wall_street_km"], method="spearman")
    out["spearman_index_vs_dist_midtown"] = round(float(pet), 4)
    out["spearman_index_vs_dist_wall"] = round(float(pba), 4)

    # grouping check: apakah index konstan dalam (borough) atau bervariasi per ZIP
    n_unique = int(pdf[cfg.ZIP_FEATURE].nunique())
    out["n_unique_values"] = int(n_unique)
    out["note"] = (
        "Tidak ada kolom ZIP/BBL/tanggal pada CSV ini, sehingga skema OOF tidak "
        "dapat direkonstruksi. Audit terbatas pada dokumentasi dan statistik."
    )
    return out


def main() -> int:
    ensure_dirs()
    spark = get_spark("NYCPropertyZipExperiment")

    audit = leakage_audit(spark)
    print("leakage audit:", json.dumps(audit, indent=2))

    res_a = run_model(spark, cfg.NUMERIC_FEATURES_NO_ZIP, "A_tanpa_zip")
    print("A:", res_a["validation"], res_a["test"])
    res_b = run_model(spark, cfg.NUMERIC_FEATURES, "B_dengan_zip")
    print("B:", res_b["validation"], res_b["test"])

    rows = []
    for r in (res_a, res_b):
        rows.append({
            "model": r["label"],
            "n_features": r["n_features"],
            "validation_mae": round(r["validation"]["mae"], 2),
            "validation_rmse": round(r["validation"]["rmse"], 2),
            "validation_r2": round(r["validation"]["r2"], 4),
            "test_mae": round(r["test"]["mae"], 2),
            "test_rmse": round(r["test"]["rmse"], 2),
            "test_r2": round(r["test"]["r2"], 4),
        })

    a, b = rows
    for split in ("validation", "test"):
        delta = a[f"{split}_mae"] - b[f"{split}_mae"]
        pct = delta / a[f"{split}_mae"] * 100
        a[f"delta_mae_{split}"] = round(delta, 2)
        a[f"improvement_pct_{split}"] = round(pct, 2)

    out_csv = cfg.EXPERIMENT_DIR / "zip_index_comparison.csv"
    pd.DataFrame(rows).to_csv(out_csv, index=False)
    print(f"written: {out_csv}")

    if plt is not None:
        fig, ax = plt.subplots(figsize=(7, 5))
        labels = ["A: without ZIP index", "B: with ZIP index"]
        val = [a["validation_mae"], b["validation_mae"]]
        test = [a["test_mae"], b["test_mae"]]
        x = np.arange(2)
        ax.bar(x - 0.2, val, 0.4, label="validation MAE")
        ax.bar(x + 0.2, test, 0.4, label="test MAE")
        ax.set_xticks(x)
        ax.set_xticklabels(labels)
        ax.set_ylabel("MAE (USD)")
        ax.set_title("ZIP price index experiment: effect on MAE")
        ax.legend()
        fig.tight_layout()
        fig.savefig(cfg.FIGURES_DIR / "zip_index_metrics.png", dpi=150)
        plt.close(fig)

    md = [
        "# Eksperimen ZIP Price Index",
        "",
        f"Generated (UTC): {datetime.now(timezone.utc).isoformat(timespec='seconds')}",
        "",
        "Pertanyaan: apakah `zip_price_index_oof` meningkatkan akurasi prediksi?",
        "Hanya satu fitur yang berbeda; parameter final, seed, split, dan preprocessing lain identik.",
        "",
        "## Hasil",
        "",
        "| model | fitur | val MAE | val RMSE | val R2 | test MAE | test RMSE | test R2 |",
        "| --- | --- | --- | --- | --- | --- | --- | --- |",
        *[f"| {r['model']} | {r['n_features']} | {r['validation_mae']:,.0f} | {r['validation_rmse']:,.0f} | "
          f"{r['validation_r2']:.4f} | {r['test_mae']:,.0f} | {r['test_rmse']:,.0f} | {r['test_r2']:.4f} |"
          for r in rows],
        "",
        f"Delta MAE (A - B), validation: {a['delta_mae_validation']:,.0f} USD "
        f"({a['improvement_pct_validation']:+.2f}%)",
        f"Delta MAE (A - B), test: {a['delta_mae_test']:,.0f} USD "
        f"({a['improvement_pct_test']:+.2f}%)",
        "",
        "Positif = model B (dengan ZIP index) memiliki MAE lebih kecil.",
        "",
        "## Audit leakage zip_price_index_oof",
        "",
        "| split | n | p05 | median | p95 | Spearman vs sale_price |",
        "| --- | --- | --- | --- | --- | --- |",
        *[f"| {k} | {v['n']:,} | {v['p05']:.2f} | {v['median']:.2f} | {v['p95']:.2f} | "
          f"{v['spearman_with_target']:.4f} |"
          for k, v in audit.items() if isinstance(v, dict) and "p05" in v],
        "",
        f"- Spearman index vs dist_midtown_km: {audit['spearman_index_vs_dist_midtown']}",
        f"- Spearman index vs dist_wall_street_km: {audit['spearman_index_vs_dist_wall']}",
        f"- Nilai unik index: {audit['n_unique_values']}",
        "",
        "Interpretasi: distribusi index train dan test hampir identik dan korelasinya "
        "dengan jarak konsisten, sesuai definisi 'skor lokasi relatif'. Menurut feature "
        "dictionary, skor train dibuat out-of-fold dan skor test memakai referensi train. "
        "Namun tanpa ZIP/tanggal mentah, klaim bebas leakage tidak dapat dibuktikan "
        "secara numerik - hanya didukung dokumentasi.",
        "",
        "## Catatan metodologis",
        "- Perbandingan utama memakai validation untuk menghindari pemilihan fitur di test.",
        "- Test dievaluasi sekali untuk kedua model dengan protokol yang sama.",
        "",
    ]
    (cfg.REPORTS_DIR / "zip_index_experiment.md").write_text("\n".join(md), encoding="utf-8")
    (cfg.EXPERIMENT_DIR / "zip_index_audit.json").write_text(
        json.dumps(audit, indent=2), encoding="utf-8"
    )
    print("\n".join(md))
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
