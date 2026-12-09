"""Eksperimen ukuran dataset dan runtime (25/50/75/100% train, 3 ulangan).

Subset diambil deterministik dan bertingkat per borough. Preprocessing di-fit
ulang pada setiap subset (bukan memakai pipeline penuh), sehingga runtime
mencerminkan biaya sebenarnya. Evaluasi memakai test set tetap (plan 7.2):
subset 100% mencakup seluruh train sehingga validation akan in-sample.

Dijalankan: python src/experiments/run_size_experiment.py
"""
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

# Jalankan sebagai skrip: src/ ada di sys.path agar paket core bisa diimpor.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import numpy as np
import pandas as pd
import psutil
from pyspark.sql import Window
from pyspark.sql import functions as F

from core import config as cfg
from core import preprocessing as prep
from core.config import ensure_dirs
from core.spark_session import get_spark, spark_config_report
from modeling.train_xgboost import evaluate, make_estimator

try:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
except Exception:  # noqa: BLE001
    plt = None


def stratified_subset(df, fraction: float, seed: int):
    """Ambil fraction baris secara acak-tertentu di dalam setiap borough."""
    w = Window.partitionBy("borough_name").orderBy(F.col("_rand"))
    counts = {r["borough_name"]: r["n"] for r in
              df.groupBy("borough_name").count().withColumnRenamed("count", "n").collect()}
    df2 = df.withColumn("_rand", F.rand(seed)).withColumn("_rn", F.row_number().over(w))
    cond = None
    for b, n in counts.items():
        limit = max(1, int(round(n * fraction)))
        c = (F.col("borough_name") == b) & (F.col("_rn") <= F.lit(limit))
        cond = c if cond is None else (cond | c)
    return df2.filter(cond).drop("_rand", "_rn")


def main() -> int:
    ensure_dirs()
    spark = get_spark("NYCPropertySizeExperiment")
    params = json.loads((cfg.REPORTS_DIR / "final_params.json").read_text(encoding="utf-8"))["params"]

    df = prep.load_validated(spark)
    train_full = df.filter(F.col(cfg.SPLIT_COL) == "train").cache()
    # Evaluasi size experiment memakai test: subset 100% mencakup seluruh train,
    # sehingga validation akan in-sample. Plan bagian 7.2 mengizinkan evaluasi
    # pada test set tetap untuk eksperimen ini; tidak ada pemilihan model dari hasilnya.
    test = df.filter(F.col(cfg.SPLIT_COL) == "test").cache()
    n_val = test.count()

    resources = {
        "cpu_logical": psutil.cpu_count(logical=True),
        "ram_total_gb": round(psutil.virtual_memory().total / 1024**3, 1),
        "default_parallelism": spark.sparkContext.defaultParallelism,
        "shuffle_partitions": spark.conf.get("spark.sql.shuffle.partitions"),
        "num_workers": 4,
        "cache_protocol": "train subset di-cache; test di-cache; Spark startup diukur terpisah",
        "spark": spark_config_report(spark),
    }

    rows = []
    for frac in cfg.SIZE_FRACTIONS:
        for rep in range(1, cfg.SIZE_REPEATS + 1):
            seed = cfg.SEED + rep
            subset = stratified_subset(train_full, frac, seed).cache()
            n_sub = subset.count()

            t0 = time.time()
            pipe = prep.build_pipeline(cfg.NUMERIC_FEATURES)
            pipe_model = pipe.fit(subset)
            sub_p = pipe_model.transform(subset).cache()
            n_train_rows = sub_p.count()
            preprocessing_s = time.time() - t0

            est = make_estimator(params)
            t1 = time.time()
            model = est.fit(sub_p)
            training_s = time.time() - t1

            metrics = evaluate(model.transform(pipe_model.transform(test)).cache())
            rows.append({
                "fraction": frac,
                "repeat": rep,
                "seed": seed,
                "train_rows": n_train_rows,
                "preprocessing_seconds": round(preprocessing_s, 3),
                "training_seconds": round(training_s, 3),
                "total_seconds": round(preprocessing_s + training_s, 3),
                "test_mae": round(metrics["mae"], 2),
                "test_rmse": round(metrics["rmse"], 2),
                "test_r2": round(metrics["r2"], 4),
            })
            print(f"frac {frac:.0%} rep {rep}: n={n_train_rows:,} pre={preprocessing_s:.1f}s "
                  f"train={training_s:.1f}s MAE={metrics['mae']:,.0f}")
            subset.unpersist()

    res = pd.DataFrame(rows)
    out_csv = cfg.EXPERIMENT_DIR / "dataset_size_runtime.csv"
    res.to_csv(out_csv, index=False)

    agg = res.groupby("fraction").agg(
        train_rows=("train_rows", "mean"),
        preprocessing_mean=("preprocessing_seconds", "mean"),
        preprocessing_std=("preprocessing_seconds", "std"),
        training_mean=("training_seconds", "mean"),
        training_std=("training_seconds", "std"),
        total_mean=("total_seconds", "mean"),
        total_std=("total_seconds", "std"),
        mae_mean=("test_mae", "mean"),
        mae_std=("test_mae", "std"),
        rmse_mean=("test_rmse", "mean"),
        r2_mean=("test_r2", "mean"),
    ).reset_index()
    agg.to_csv(cfg.EXPERIMENT_DIR / "dataset_size_runtime_summary.csv", index=False)

    if plt is not None:
        fig, ax = plt.subplots(figsize=(7, 5))
        ax.errorbar(agg["train_rows"], agg["preprocessing_mean"], yerr=agg["preprocessing_std"],
                    marker="o", capsize=4, label="preprocessing")
        ax.errorbar(agg["train_rows"], agg["training_mean"], yerr=agg["training_std"],
                    marker="s", capsize=4, label="training")
        ax.set_xlabel("Training rows")
        ax.set_ylabel("Runtime (seconds)")
        ax.set_title("Dataset size vs runtime (mean +/- std, 3 repeats)")
        ax.legend()
        fig.tight_layout()
        fig.savefig(cfg.FIGURES_DIR / "dataset_size_runtime.png", dpi=150)
        plt.close(fig)

        fig, ax = plt.subplots(figsize=(7, 5))
        ax.errorbar(agg["train_rows"], agg["mae_mean"], yerr=agg["mae_std"],
                    marker="o", capsize=4)
        ax.set_xlabel("Training rows")
        ax.set_ylabel("Test MAE (USD)")
        ax.set_title("Dataset size vs test MAE")
        fig.tight_layout()
        fig.savefig(cfg.FIGURES_DIR / "dataset_size_metrics.png", dpi=150)
        plt.close(fig)

    md = [
        "# Eksperimen Ukuran Dataset dan Runtime",
        "",
        f"Generated (UTC): {datetime.now(timezone.utc).isoformat(timespec='seconds')}",
        "",
        "Parameter model dibekukan pada konfigurasi final; hanya ukuran training yang berubah.",
        f"{cfg.SIZE_REPEATS} ulangan per ukuran, subset bertingkat per borough, seed deterministik.",
        "",
        "## Resource",
        f"- CPU logical: {resources['cpu_logical']}, RAM {resources['ram_total_gb']} GB",
        f"- Spark: {spark.version}, default parallelism {resources['default_parallelism']}, "
        f"shuffle partitions {resources['shuffle_partitions']}",
        f"- num_workers XGBoost: {resources['num_workers']}",
        "",
        "## Ringkasan (mean +/- std)",
        "",
        "| fraction | train rows | preprocessing (s) | training (s) | total (s) | test MAE | test RMSE | test R2 |",
        "| --- | --- | --- | --- | --- | --- | --- | --- |",
        *[
            f"| {r.fraction:.0%} | {r.train_rows:,.0f} | {r.preprocessing_mean:.2f} +/- {r.preprocessing_std:.2f} | "
            f"{r.training_mean:.2f} +/- {r.training_std:.2f} | {r.total_mean:.2f} | "
            f"{r.mae_mean:,.0f} | {r.rmse_mean:,.0f} | {r.r2_mean:.4f} |"
            for r in agg.itertuples()
        ],
        "",
        "## Catatan",
        "- Spark startup tidak dihitung sebagai bagian dari runtime per run; diukur terpisah "
        "(seluruh run berada dalam satu SparkSession).",
        "- Local mode pada satu device bukan bukti skalabilitas cluster multi-node.",
        "- Evaluasi memakai test set tetap karena subset 100% sama dengan seluruh train "
        "(validation akan in-sample). Parameter sudah dibekukan sebelum eksperimen; "
        "hasil ini tidak dipakai untuk memilih model.",
        "",
    ]
    (cfg.REPORTS_DIR / "dataset_size_experiment.md").write_text("\n".join(md), encoding="utf-8")
    (cfg.EXPERIMENT_DIR / "dataset_size_environment.json").write_text(
        json.dumps(resources, indent=2, default=str), encoding="utf-8"
    )
    print("\n".join(md))
    print(f"written: {out_csv}")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
