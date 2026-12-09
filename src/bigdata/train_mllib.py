"""Baseline Spark MLlib untuk valuasi properti NYC.

Tujuan:
  - Memenuhi persyaratan panduan "melatih model menggunakan Spark MLlib".
  - Menyalin input tervalidasi XGBoost ke HDFS lalu membaca salinan tersebut.
  - Memakai fitur, target, dan split yang identik dengan tahap XGBoost,
    sehingga hasilnya dapat dibandingkan apel-ke-apel.

Algoritma: LinearRegression dan GBTRegressor (keduanya Spark MLlib).
Preprocessing: Imputer(median) + StringIndexer + OneHotEncoder + VectorAssembler,
sama dengan src/core/preprocessing.py.

Jalankan dari root proyek:
  cd src && PYTHONPATH=$PWD /root/venv-nyc/bin/python -m bigdata.train_mllib
"""
import json
import sys
import time
from datetime import datetime, timezone

import numpy as np
import pandas as pd
from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import Imputer, OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.ml.regression import GBTRegressor, LinearRegression
from pyspark.sql import functions as F

from . import config as cfg
from .spark_session import get_spark, spark_config_report

NUMERIC_FEATURES = [
    "gross_square_feet",
    "numfloors",
    "property_age",
    "lotarea",
    "zip_price_index_oof",
    "dist_midtown_km",
    "dist_wall_street_km",
    "family_type",
]
CATEGORICAL_FEATURES = ["borough_name"]
TARGET = "sale_price"
SPLIT_COL = "data_split"

MODEL_DIR = cfg.PROJECT_ROOT / "models" / "mllib_baseline"
METRICS_LOCAL = cfg.PROJECT_ROOT / "data" / "output" / "metrics" / "mllib_baseline_test_metrics.json"
PRED_LOCAL = cfg.PROJECT_ROOT / "data" / "output" / "predictions" / "mllib_baseline_test_predictions.parquet"
FIGURE = cfg.PROJECT_ROOT / "results" / "figures" / "mllib_vs_xgboost.png"
HDFS_PRED = f"{cfg.HDFS_BASE}/analytics/mllib_baseline_predictions"
HDFS_METRICS = f"{cfg.HDFS_BASE}/analytics/mllib_baseline_metrics"
XGBOOST_INPUT_LOCAL = (
    cfg.PROJECT_ROOT / "data" / "interim" / "validated" /
    "nyc_housing_validated.parquet"
)


def local_uri(path) -> str:
    """Path lokal eksplisit: Spark defaultFS di sesi ini HDFS."""
    return "file://" + str(path)


def stage_xgboost_input_to_hdfs(spark):
    """Stage the exact XGBoost input in HDFS and verify the round trip."""
    if not XGBOOST_INPUT_LOCAL.exists():
        raise FileNotFoundError(
            f"Missing validated XGBoost input: {XGBOOST_INPUT_LOCAL}. "
            "Run src/preparation/validate_input.py before this benchmark."
        )

    required = NUMERIC_FEATURES + CATEGORICAL_FEATURES + [TARGET, SPLIT_COL]
    source = spark.read.parquet(local_uri(XGBOOST_INPUT_LOCAL))
    missing = sorted(set(required) - set(source.columns))
    if missing:
        raise ValueError(f"Validated XGBoost input is missing columns: {missing}")

    source = source.select(*required)
    source.write.mode("overwrite").parquet(cfg.HDFS_XGBOOST_MODEL_INPUT)
    staged = spark.read.parquet(cfg.HDFS_XGBOOST_MODEL_INPUT).select(*required)

    source_rows = source.count()
    staged_rows = staged.count()
    source_only = source.exceptAll(staged).count()
    staged_only = staged.exceptAll(source).count()
    if source_rows != staged_rows or source_only or staged_only:
        raise RuntimeError(
            "HDFS staging did not preserve the XGBoost input exactly: "
            f"source_rows={source_rows}, staged_rows={staged_rows}, "
            f"source_only={source_only}, staged_only={staged_only}"
        )
    print(
        f"Staged exact XGBoost input to {cfg.HDFS_XGBOOST_MODEL_INPUT}: "
        f"{staged_rows:,} rows; bidirectional differences=0"
    )
    return staged, {
        "rows_source": source_rows,
        "rows_hdfs": staged_rows,
        "source_only_rows": source_only,
        "hdfs_only_rows": staged_only,
        "verified_columns": required,
    }


def build_pipeline(estimator) -> Pipeline:
    imputer = Imputer(
        inputCols=NUMERIC_FEATURES, outputCols=NUMERIC_FEATURES, strategy="median"
    )
    indexer = StringIndexer(
        inputCols=CATEGORICAL_FEATURES,
        outputCols=[f"{c}_index" for c in CATEGORICAL_FEATURES],
        handleInvalid="keep",
    )
    encoder = OneHotEncoder(
        inputCols=[f"{c}_index" for c in CATEGORICAL_FEATURES],
        outputCols=[f"{c}_ohe" for c in CATEGORICAL_FEATURES],
        dropLast=False,
    )
    assembler = VectorAssembler(
        inputCols=NUMERIC_FEATURES + [f"{c}_ohe" for c in CATEGORICAL_FEATURES],
        outputCol="features",
    )
    return Pipeline(stages=[imputer, indexer, encoder, assembler, estimator])


def _pandas_metrics(pdf: pd.DataFrame) -> dict:
    y = pdf["sale_price"].to_numpy(dtype=float)
    p = pdf["prediction"].to_numpy(dtype=float)
    err = p - y
    return {
        "mae": float(np.mean(np.abs(err))),
        "rmse": float(np.sqrt(np.mean(err ** 2))),
        "r2": float(1 - np.sum(err ** 2) / np.sum((y - y.mean()) ** 2)),
        "mape_pct": float(100 * np.mean(np.abs(err) / y)),
        "median_ae": float(np.median(np.abs(err))),
    }


def _per_borough(pdf: pd.DataFrame) -> dict:
    out = {}
    for name, g in pdf.groupby("borough_name"):
        m = _pandas_metrics(g)
        m["n"] = int(len(g))
        out[str(name)] = {k: round(v, 4) if k != "n" else v for k, v in m.items()}
    return dict(sorted(out.items(), key=lambda kv: -kv[1]["n"]))


def train_one(spark, train, test, estimator, name: str) -> dict:
    t0 = time.time()
    pipeline = build_pipeline(estimator)
    model = pipeline.fit(train)
    fit_seconds = time.time() - t0

    t1 = time.time()
    preds = model.transform(test).select(
        TARGET, "prediction", "borough_name", SPLIT_COL
    )
    pred_rows = preds.count()
    preds_pdf = preds.toPandas()
    score_seconds = time.time() - t1

    ev = RegressionEvaluator(labelCol=TARGET, predictionCol="prediction")
    extra = _pandas_metrics(preds_pdf)
    vector_size = int(
        model.transform(train.limit(1)).select("features").first()[0].size
    )
    metrics = {
        "mae": ev.evaluate(preds, {ev.metricName: "mae"}),
        "rmse": ev.evaluate(preds, {ev.metricName: "rmse"}),
        "r2": ev.evaluate(preds, {ev.metricName: "r2"}),
        "mape_pct": extra["mape_pct"],
        "median_ae": extra["median_ae"],
        "n_test": pred_rows,
        "vector_size": vector_size,
        "fit_seconds": round(fit_seconds, 2),
        "score_seconds": round(score_seconds, 2),
        "per_borough": _per_borough(preds_pdf),
    }
    metrics["mae"] = round(metrics["mae"], 4)
    metrics["rmse"] = round(metrics["rmse"], 4)
    metrics["r2"] = round(metrics["r2"], 6)
    metrics["mape_pct"] = round(metrics["mape_pct"], 4)
    metrics["median_ae"] = round(metrics["median_ae"], 4)

    MODEL_DIR.mkdir(parents=True, exist_ok=True)
    model.write().overwrite().save(local_uri(MODEL_DIR / name))

    from pyspark.ml import PipelineModel

    reloaded = PipelineModel.load(local_uri(MODEL_DIR / name))
    sample = reloaded.transform(test.limit(5)).select(TARGET, "prediction").collect()
    metrics["reload_check"] = [
        {"actual": float(r[TARGET]), "prediction": float(r["prediction"])} for r in sample
    ]

    preds = preds.withColumn("model", F.lit(name))
    return {"name": name, "model": model, "metrics": metrics, "preds": preds,
            "feature_importance": _importance(model)}


def _importance(model) -> list:
    stage = model.stages[-1]
    try:
        importances = stage.featureImportances.toArray()
    except Exception:
        return []
    names = NUMERIC_FEATURES + [f"borough_ohe_{i}" for i in range(len(importances) - len(NUMERIC_FEATURES))]
    pairs = sorted(zip(names, importances.tolist()), key=lambda kv: -kv[1])
    return [{"feature": k, "importance": round(float(v), 6)} for k, v in pairs]


def _load_xgb_metrics() -> dict:
    path = cfg.PROJECT_ROOT / "data" / "output" / "metrics" / "final_test_metrics.json"
    two = cfg.PROJECT_ROOT / "data" / "output" / "metrics" / "two_stage_test_metrics.json"
    comparison = cfg.PROJECT_ROOT / "data" / "output" / "metrics" / "model_comparison.json"
    out = {}
    if path.exists():
        d = json.loads(path.read_text(encoding="utf-8"))
        out["xgboost_baseline"] = {k: d.get(k) for k in ("mae", "rmse", "r2", "mape")}
    if two.exists():
        d = json.loads(two.read_text(encoding="utf-8"))
        out["xgboost_two_stage"] = {k: d["test_metrics"].get(k) for k in ("mae", "rmse", "r2", "mape")}
    if comparison.exists():
        d = json.loads(comparison.read_text(encoding="utf-8"))
        for name, key in (
            ("xgboost_baseline", "baseline"),
            ("xgboost_two_stage", "two_stage"),
        ):
            if name in out:
                out[name]["median_ae"] = d[key]["median_ae"]
    return out


def _plot(results: dict) -> None:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    labels, maes, rmses = [], [], []
    pretty = {
        "xgboost_baseline": "XGBoost baseline",
        "xgboost_two_stage": "XGBoost dua tahap",
        "mllib_linear_regression": "MLlib LinearRegression",
        "mllib_gbt_regressor": "MLlib GBTRegressor",
    }
    for name, r in results.items():
        labels.append(pretty.get(name, name))
        maes.append(r["mae"])
        rmses.append(r["rmse"])
    x = np.arange(len(labels))
    fig, axes = plt.subplots(1, 2, figsize=(11, 4.5))
    axes[0].bar(x, maes, color=["#4C72B0", "#55A868", "#C44E52", "#8172B2"][: len(x)])
    axes[0].set_title("MAE test (USD)")
    axes[0].set_xticks(x, labels, rotation=20, ha="right")
    axes[0].grid(axis="y", alpha=0.3)
    axes[1].bar(x, rmses, color=["#4C72B0", "#55A868", "#C44E52", "#8172B2"][: len(x)])
    axes[1].set_title("RMSE test (USD)")
    axes[1].set_xticks(x, labels, rotation=20, ha="right")
    axes[1].grid(axis="y", alpha=0.3)
    fig.suptitle("Perbandingan Spark MLlib vs tahap XGBoost (test, n=3.873)")
    fig.tight_layout()
    FIGURE.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(FIGURE, dpi=150)
    plt.close(fig)


def main() -> int:
    t_start = time.time()
    spark = get_spark("NYCPropertyMLlibBaseline")
    cfg.ensure_dirs()
    MODEL_DIR.mkdir(parents=True, exist_ok=True)
    PRED_LOCAL.parent.mkdir(parents=True, exist_ok=True)

    df, staging_verification = stage_xgboost_input_to_hdfs(spark)
    for c in NUMERIC_FEATURES + [TARGET]:
        df = df.withColumn(c, F.col(c).cast("double"))
    rows = df.count()
    train = df.filter(F.col(SPLIT_COL) == "train")
    test = df.filter(F.col(SPLIT_COL) == "test")
    n_train, n_test = train.count(), test.count()
    print(f"rows={rows:,} train={n_train:,} test={n_test:,}")

    estimators = {
        "mllib_linear_regression": LinearRegression(
            featuresCol="features", labelCol=TARGET, maxIter=100, regParam=0.1,
            elasticNetParam=0.0, standardization=True,
        ),
        "mllib_gbt_regressor": GBTRegressor(
            featuresCol="features", labelCol=TARGET, maxIter=100, maxDepth=4,
            stepSize=0.05, subsamplingRate=0.8, seed=cfg.SEED,
        ),
    }

    results = {}
    importances = {}
    preds_all = []
    for name, est in estimators.items():
        print(f"training {name} ...")
        r = train_one(spark, train, test, est, name)
        results[name] = r["metrics"]
        importances[name] = r["feature_importance"]
        print(f"  MAE={r['metrics']['mae']:,.2f} RMSE={r['metrics']['rmse']:,.2f} "
              f"R2={r['metrics']['r2']:.4f} fit={r['metrics']['fit_seconds']}s")
        preds_all.append(r["preds"])

    # gabungkan prediksi, tulis ke HDFS + lokal
    from functools import reduce
    from pyspark.sql import DataFrame
    combined = reduce(DataFrame.unionByName, preds_all)
    combined.write.mode("overwrite").parquet(HDFS_PRED)
    combined.repartition(1).write.mode("overwrite").parquet(local_uri(PRED_LOCAL))

    xgb = _load_xgb_metrics()
    comparison = {**xgb, **results}
    _plot(comparison)

    report = {
        "generated_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "dataset_hdfs": cfg.HDFS_XGBOOST_MODEL_INPUT,
        "dataset_source_local": str(XGBOOST_INPUT_LOCAL),
        "dataset_source_local_relative": XGBOOST_INPUT_LOCAL.relative_to(
            cfg.PROJECT_ROOT
        ).as_posix(),
        "dataset_staging_verification": staging_verification,
        "candidate_dataset_note": (
            "The raw-data model_ready_candidate was not used because its "
            "zip_price_index_oof values differ from the validated XGBoost input."
        ),
        "algorithm": ["LinearRegression (Spark MLlib)", "GBTRegressor (Spark MLlib)"],
        "features": NUMERIC_FEATURES,
        "categorical_features": CATEGORICAL_FEATURES,
        "target": TARGET,
        "split": {"train": n_train, "test": n_test, "source": "XGBoost validated input data_split"},
        "rows": rows,
        "preprocessing": "Imputer(median) + StringIndexer + OneHotEncoder + VectorAssembler (fit pada train)",
        "family_type_mapping": {"1 Family": 1, "2 Family": 2, "3 Family": 3},
        "spark": spark_config_report(spark),
        "results": results,
        "comparison": comparison,
        "feature_importance_gbt": importances.get("mllib_gbt_regressor", []),
        "hdfs_predictions": HDFS_PRED,
        "total_seconds": round(time.time() - t_start, 2),
        "note": (
            "Baseline MLlib memakai fitur, target, dan split yang sama dengan XGBoost; "
            "perbedaan metrik mencerminkan algoritma, bukan data."
        ),
    }

    cfg.REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    (cfg.REPORTS_DIR / "mllib_baseline.json").write_text(
        json.dumps(report, indent=2, default=str), encoding="utf-8"
    )
    METRICS_LOCAL.parent.mkdir(parents=True, exist_ok=True)
    METRICS_LOCAL.write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")

    # ringkasan metrik ke HDFS (JSON kecil)
    spark.createDataFrame(
        [(k, float(v.get("mae") or 0), float(v.get("r2") or 0)) for k, v in comparison.items()],
        ["model", "mae", "r2"],
    ).write.mode("overwrite").json(HDFS_METRICS)

    # laporan markdown
    def fmt(v):
        return f"{v:,.0f}" if isinstance(v, (int, float)) else "-"

    def pct(m):
        # XGBoost menyimpan MAPE sebagai fraksi (0,3778), MLlib sebagai persen (37,78)
        if m.get("mape_pct") is not None:
            return float(m["mape_pct"])
        return 100 * float(m.get("mape") or 0)

    md = [
        "# Baseline Spark MLlib",
        "",
        f"Generated (UTC): {report['generated_utc']}  ",
        f"Data: `{cfg.HDFS_XGBOOST_MODEL_INPUT}` (Parquet HDFS), {rows:,} baris  ",
        f"Split: train {n_train:,} / test {n_test:,} (sama dengan tahap XGBoost)",
        f"Input lokal yang di-stage: `{XGBOOST_INPUT_LOCAL.relative_to(cfg.PROJECT_ROOT).as_posix()}`  ",
        "Verifikasi staging: salinan HDFS identik dua arah pada seluruh fitur, target, dan split.",
        "",
        "## Hasil test",
        "",
        "| model | MAE | RMSE | R² | MAPE | Median AE | waktu latih |",
        "| --- | --- | --- | --- | --- | --- | --- |",
    ]
    for name, m in comparison.items():
        md.append(
            f"| {name} | {fmt(m.get('mae'))} | {fmt(m.get('rmse'))} | "
            f"{m.get('r2'):.4f} | {pct(m):.2f}% | "
            f"{fmt(m.get('median_ae'))} | {m.get('fit_seconds', '-')} s |"
        )
    md += [
        "",
        "Catatan: MAPE XGBoost disimpan sebagai fraksi (0,3778) dan MLlib sebagai persen (37,78); "
        "keduanya ditampilkan dalam persen.",
        "",
        "## Fitur dan kesetaraan dengan XGBoost",
        "",
        f"- Numerik: {', '.join(NUMERIC_FEATURES)}",
        f"- Kategorikal: {', '.join(CATEGORICAL_FEATURES)} (StringIndexer + OneHotEncoder)",
        "- `family_type` dipetakan 1/2/3 seperti pada `src/core/preprocessing.py`.",
        "- Pipeline preprocessing di-fit hanya pada train, lalu diterapkan ke test.",
        "- Dataset `model_ready_candidate` dari ETL mentah tidak dipakai karena nilai "
        "`zip_price_index_oof`-nya berbeda dari input XGBoost; input validasi XGBoost "
        "disalin persis ke HDFS sebelum training.",
        "",
        "## Feature importance GBT",
        "",
        "| fitur | importance |",
        "| --- | --- |",
        *[f"| {f['feature']} | {f['importance']:.4f} |" for f in report["feature_importance_gbt"][:10]],
        "",
        "## Interpretasi",
        "",
        "- Baseline MLlib membuktikan rantai HDFS → Spark → MLlib berjalan end-to-end.",
        "- Selisih terhadap XGBoost menunjukkan nilai tambah gradient boosting "
        "dibanding model linier dan GBT bawaan MLlib pada data ini.",
        "- RMSE tetap didominasi transaksi ekstrem; MAE lebih mewakili galat tipikal.",
        "",
        f"Grafik: `{FIGURE.relative_to(cfg.PROJECT_ROOT)}`  ",
        f"Prediksi HDFS: `{HDFS_PRED}`  ",
        f"Model: `{MODEL_DIR.relative_to(cfg.PROJECT_ROOT)}/`",
        "",
    ]
    (cfg.REPORTS_DIR / "mllib_baseline.md").write_text("\n".join(md), encoding="utf-8")
    print("\n".join(md))
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
