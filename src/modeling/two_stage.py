"""Model dua tahap: klasifikasi ambang harga + regressor per segmen.

Tahap 1: SparkXGBClassifier memprediksi probabilitas sale_price >= 2 juta USD.
Tahap 2: dua SparkXGBRegressor terpisah, dilatih pada segmen < 2 juta dan
         >= 2 juta. Prediksi akhir = p(high) * pred_high + (1-p) * pred_low.

Mode:
  python src/modeling/two_stage.py --mode validation   # bandingkan dengan baseline di validation
  python src/modeling/two_stage.py --mode final        # fit seluruh train, evaluasi test sekali

Aturan yang sama dengan pipeline utama: validation hanya untuk perbandingan,
test hanya disentuh pada mode final setelah konfigurasi dibekukan.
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
from pyspark.ml.evaluation import BinaryClassificationEvaluator, RegressionEvaluator
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from core import config as cfg
from core import preprocessing as prep
from core.config import ensure_dirs
from core.spark_session import get_spark
from modeling.train_xgboost import _chosen_params, make_estimator

THRESHOLD = 2_000_000.0
CLASSIFIER_PARAMS = {
    "n_estimators": 300,
    "max_depth": 6,
    "learning_rate": 0.03,
    "min_child_weight": 1,
    "subsample": 0.80,
    "colsample_bytree": 0.70,
    "gamma": 0.0,
    "reg_alpha": 0.0,
    "reg_lambda": 2.0,
}

VALIDATION_JSON = cfg.REPORTS_DIR / "two_stage_validation.json"
FINAL_JSON = cfg.METRICS_DIR / "two_stage_test_metrics.json"
PRED_PATH = cfg.PREDICTIONS_DIR / "two_stage_test_predictions.parquet"


def make_classifier():
    from xgboost.spark import SparkXGBClassifier

    return SparkXGBClassifier(
        features_col="features",
        label_col="is_high",
        prediction_col="class_prediction",
        probability_col="class_probability",
        num_workers=4,
        seed=cfg.SEED,
        verbosity=0,
        **CLASSIFIER_PARAMS,
    )


def add_label(df: DataFrame) -> DataFrame:
    return df.withColumn(
        "is_high", F.when(F.col(cfg.TARGET) >= THRESHOLD, 1.0).otherwise(0.0)
    )


def add_band(df: DataFrame) -> DataFrame:
    return df.withColumn(
        "price_band",
        F.when(F.col(cfg.TARGET) < 500_000, "1_<500k")
        .when(F.col(cfg.TARGET) < 2_000_000, "2_500k-2M")
        .when(F.col(cfg.TARGET) < 5_000_000, "3_2M-5M")
        .otherwise("4_>=5M"),
    )


def regression_metrics(pred_df: DataFrame, pred_col: str = "prediction") -> dict:
    out = {}
    for m in ("mae", "rmse", "r2"):
        ev = RegressionEvaluator(
            metricName=m, labelCol=cfg.TARGET, predictionCol=pred_col
        )
        out[m] = float(ev.evaluate(pred_df))
    row = pred_df.select(
        F.mean(
            F.when(
                F.col(cfg.TARGET) != 0,
                F.abs(F.col(cfg.TARGET) - F.col(pred_col)) / F.col(cfg.TARGET),
            )
        ).alias("mape"),
        F.expr(f"percentile_approx(abs({cfg.TARGET} - {pred_col}), 0.5)").alias(
            "median_ae"
        ),
    ).first()
    out["mape"] = float(row["mape"])
    out["median_ae"] = float(row["median_ae"])
    return out


def combine_predictions(base: DataFrame, prob_col: str = "class_probability") -> DataFrame:
    return base.withColumn(
        "prediction",
        F.greatest(
            F.lit(0.0),
            vector_to_array(F.col(prob_col))[1] * F.col("pred_high")
            + (1.0 - vector_to_array(F.col(prob_col))[1]) * F.col("pred_low"),
        ),
    )


def fit_stage(train: DataFrame, params: dict) -> dict:
    """Fit classifier + dua regressor pada satu DataFrame training berfitur."""
    train = add_label(train).cache()
    t0 = time.time()
    clf = make_classifier().fit(train)
    classifier_seconds = time.time() - t0

    low = train.filter(F.col("is_high") < 0.5).cache()
    high = train.filter(F.col("is_high") >= 0.5).cache()
    n_low, n_high = low.count(), high.count()

    t0 = time.time()
    low_model = make_estimator(params).fit(low)
    low_seconds = time.time() - t0
    t0 = time.time()
    high_model = make_estimator(params).fit(high)
    high_seconds = time.time() - t0

    out = {
        "classifier": clf,
        "low_model": low_model,
        "high_model": high_model,
        "seconds": {
            "classifier": round(classifier_seconds, 2),
            "low_regressor": round(low_seconds, 2),
            "high_regressor": round(high_seconds, 2),
        },
        "n_low": n_low,
        "n_high": n_high,
    }
    return out


def predict(fitted: dict, df: DataFrame) -> DataFrame:
    p = fitted["classifier"].transform(add_label(df))
    p = fitted["low_model"].transform(p).withColumnRenamed("prediction", "pred_low")
    p = fitted["high_model"].transform(p).withColumnRenamed("prediction", "pred_high")
    return combine_predictions(p).withColumn(
        "residual", F.col(cfg.TARGET) - F.col("prediction")
    ).withColumn("abs_error", F.abs(F.col("residual")))


def classification_metrics(pred: DataFrame) -> dict:
    auc = BinaryClassificationEvaluator(
        labelCol="is_high", rawPredictionCol="class_probability",
        metricName="areaUnderROC",
    ).evaluate(pred)
    acc = pred.select(
        F.mean(
            F.when(F.col("class_prediction") == F.col("is_high"), 1.0).otherwise(0.0)
        ).alias("acc")
    ).first()["acc"]
    return {"auc": float(auc), "accuracy": float(acc)}


def band_table(pred: DataFrame, pred_col: str = "prediction") -> dict:
    rows = (
        add_band(pred)
        .groupBy("price_band")
        .agg(
            F.count("*").alias("n"),
            F.mean(F.abs(F.col(cfg.TARGET) - F.col(pred_col))).alias("mae"),
            F.expr(
                f"percentile_approx(abs({cfg.TARGET} - {pred_col}), 0.5)"
            ).alias("median_ae"),
        )
        .orderBy("price_band")
        .collect()
    )
    return {
        r["price_band"]: {
            "n": int(r["n"]),
            "mae": float(r["mae"]),
            "median_ae": float(r["median_ae"]),
        }
        for r in rows
    }


def borough_table(pred: DataFrame) -> dict:
    rows = (
        pred.groupBy("borough_name")
        .agg(
            F.count("*").alias("n"),
            F.mean(F.abs(F.col(cfg.TARGET) - F.col("prediction"))).alias("mae"),
            F.sqrt(F.mean(F.pow(F.col(cfg.TARGET) - F.col("prediction"), 2))).alias("rmse"),
        )
        .collect()
    )
    return {
        r["borough_name"]: {
            "n": int(r["n"]),
            "mae": float(r["mae"]),
            "rmse": float(r["rmse"]),
        }
        for r in rows
    }


def _write_validation_report(result: dict) -> None:
    b = result["baseline"]["metrics"]
    t = result["two_stage"]["metrics"]
    delta = b["mae"] - t["mae"]
    lines = [
        "# Two-Stage Validation Report",
        "",
        f"Generated (UTC): {result['generated_utc']}",
        "",
        f"Ambang klasifikasi: {THRESHOLD:,.0f} USD. Train-core "
        f"{result['n_train_core']:,} baris, validation {result['n_validation']:,} baris.",
        "Kedua model memakai pipeline preprocessing dan parameter regressor yang sama; "
        "hanya arsitekturnya yang berbeda.",
        "",
        "## Perbandingan keseluruhan (validation)",
        "",
        "| model | MAE | RMSE | R2 | MAPE | median AE |",
        "| --- | --- | --- | --- | --- | --- |",
        f"| baseline satu tahap | {b['mae']:,.0f} | {b['rmse']:,.0f} | {b['r2']:.4f} | {b['mape']:.4f} | {b['median_ae']:,.0f} |",
        f"| dua tahap | {t['mae']:,.0f} | {t['rmse']:,.0f} | {t['r2']:.4f} | {t['mape']:.4f} | {t['median_ae']:,.0f} |",
        f"| selisih (baseline - dua tahap) | {delta:,.0f} | {b['rmse'] - t['rmse']:,.0f} | "
        f"{t['r2'] - b['r2']:+.4f} | {b['mape'] - t['mape']:+.4f} | "
        f"{b['median_ae'] - t['median_ae']:,.0f} |",
        "",
        f"Klasifikasi tahap 1: AUC {result['two_stage']['classification']['auc']:.4f}, "
        f"akurasi {result['two_stage']['classification']['accuracy']:.4f} "
        f"(proporsi aktual >= 2 juta: {result['two_stage']['n_actual_high'] / result['n_validation']:.4f}).",
        "",
        "## MAE per segmen harga",
        "",
        "| segmen | n | baseline MAE | dua tahap MAE | selisih |",
        "| --- | --- | --- | --- | --- |",
    ]
    for band, v in result["two_stage"]["by_band"].items():
        bb = result["baseline"]["by_band"][band]
        lines.append(
            f"| {band} | {v['n']} | {bb['mae']:,.0f} | {v['mae']:,.0f} | {bb['mae'] - v['mae']:+,.0f} |"
        )
    lines += [
        "",
        "## Waktu fit (train-core)",
        "",
        "| komponen | detik |",
        "| --- | --- |",
        *[f"| {k} | {v:.1f} |" for k, v in result["fit_seconds"].items()],
        "",
        "## Catatan",
        "- Angka validation dipakai untuk memilih arsitektur, bukan klaim akhir.",
        "- Test tidak dibaca pada mode ini.",
        "",
    ]
    (cfg.REPORTS_DIR / "two_stage_validation.md").write_text(
        "\n".join(lines), encoding="utf-8"
    )
    print("\n".join(lines))


def mode_validation(spark) -> None:
    data = prep.fit_and_transform(spark)
    train_core = data["train_core"].cache()
    validation = data["validation"].cache()
    params = _chosen_params()

    print("fit baseline satu tahap ...")
    t0 = time.time()
    baseline_model = make_estimator(params).fit(train_core)
    baseline_seconds = round(time.time() - t0, 2)
    base_pred = baseline_model.transform(validation)

    print("fit dua tahap ...")
    fitted = fit_stage(train_core, params)
    two_pred = predict(fitted, validation)

    result = {
        "generated_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "threshold": THRESHOLD,
        "params_regressor": params,
        "params_classifier": CLASSIFIER_PARAMS,
        "n_train_core": data["counts"]["train_core"],
        "n_validation": data["counts"]["validation"],
        "fit_seconds": {**fitted["seconds"], "baseline": baseline_seconds},
        "baseline": {
            "metrics": regression_metrics(base_pred),
            "by_band": band_table(base_pred),
        },
        "two_stage": {
            "metrics": regression_metrics(two_pred),
            "classification": classification_metrics(two_pred),
            "by_band": band_table(two_pred),
            "n_actual_high": int(
                two_pred.filter(F.col("is_high") >= 0.5).count()
            ),
            "n_train_low": fitted["n_low"],
            "n_train_high": fitted["n_high"],
        },
    }
    VALIDATION_JSON.write_text(json.dumps(result, indent=2), encoding="utf-8")
    _write_validation_report(result)


def _figures(pdf: pd.DataFrame) -> None:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    y = pdf["sale_price"].to_numpy()
    yhat = pdf["prediction"].to_numpy()

    fig, ax = plt.subplots(figsize=(7, 6))
    ax.scatter(y, yhat, s=8, alpha=0.35, edgecolors="none")
    lim = np.percentile(np.concatenate([y, yhat]), 99.5)
    ax.plot([0, lim], [0, lim], color="red", lw=1, ls="--", label="perfect prediction")
    ax.set_xlim(0, lim)
    ax.set_ylim(0, lim)
    ax.set_xlabel("Actual sale price (USD)")
    ax.set_ylabel("Predicted sale price (USD)")
    ax.set_title("Two-stage model: actual vs predicted (test, capped at p99.5)")
    ax.legend()
    fig.tight_layout()
    fig.savefig(cfg.FIGURES_DIR / "two_stage_actual_vs_predicted.png", dpi=150)
    plt.close(fig)

    order = ["1_<500k", "2_500k-2M", "3_2M-5M", "4_>=5M"]
    grp = (
        pdf.groupby("price_band")["abs_error"].mean().reindex(order).dropna()
    )
    fig, ax = plt.subplots(figsize=(8, 5))
    ax.bar(range(len(grp)), grp.values, color="#4472c4")
    ax.set_xticks(range(len(grp)))
    ax.set_xticklabels(grp.index)
    ax.set_ylabel("MAE (USD)")
    ax.set_title("Two-stage model: MAE per price band (test)")
    fig.tight_layout()
    fig.savefig(cfg.FIGURES_DIR / "two_stage_error_by_band.png", dpi=150)
    plt.close(fig)

    resid = pdf["residual"].to_numpy()
    fig, ax = plt.subplots(figsize=(7, 5))
    ax.hist(resid, bins=80, color="#4472c4")
    ax.axvline(0, color="red", lw=1)
    ax.set_xlabel("Residual = actual - prediction (USD)")
    ax.set_ylabel("Jumlah transaksi")
    ax.set_title("Two-stage model: distribusi residual (test)")
    fig.tight_layout()
    fig.savefig(cfg.FIGURES_DIR / "two_stage_residual_distribution.png", dpi=150)
    plt.close(fig)


def mode_final(spark) -> None:
    params = _chosen_params()
    df = prep.load_validated(spark)
    train_full = df.filter(F.col(cfg.SPLIT_COL) == "train").cache()
    test = df.filter(F.col(cfg.SPLIT_COL) == "test").cache()

    t0 = time.time()
    pipe_model = prep.build_pipeline(cfg.NUMERIC_FEATURES).fit(train_full)
    train_p = pipe_model.transform(train_full).cache()
    test_p = pipe_model.transform(test).cache()
    preprocessing_seconds = round(time.time() - t0, 2)
    n_train, n_test = train_p.count(), test_p.count()

    fitted = fit_stage(train_p, params)
    pred = predict(fitted, test_p).cache()
    pred_train = predict(fitted, train_p)

    metrics = regression_metrics(pred)
    train_metrics = regression_metrics(pred_train)
    cls = classification_metrics(pred)

    root = cfg.TWO_STAGE_MODEL_DIR
    root.mkdir(parents=True, exist_ok=True)
    pipe_model.write().overwrite().save(cfg.local_uri(root / "preprocessor"))
    fitted["classifier"].write().overwrite().save(cfg.local_uri(root / "classifier"))
    fitted["low_model"].write().overwrite().save(cfg.local_uri(root / "regressor_low"))
    fitted["high_model"].write().overwrite().save(cfg.local_uri(root / "regressor_high"))

    out = (
        add_band(pred)
        .select(
            cfg.SPLIT_COL, "borough_name", "price_band", cfg.TARGET,
            "is_high", "class_prediction", "pred_low", "pred_high", "prediction",
            "residual", "abs_error",
        )
        .withColumn(
            "ape",
            F.when(F.col(cfg.TARGET) != 0, F.abs(F.col("residual")) / F.col(cfg.TARGET)),
        )
        .repartition(1)
    )
    out.write.mode("overwrite").parquet(cfg.local_uri(PRED_PATH))

    result = {
        "generated_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "threshold": THRESHOLD,
        "params_regressor": params,
        "params_classifier": CLASSIFIER_PARAMS,
        "train_rows": n_train,
        "test_rows": n_test,
        "n_train_low": fitted["n_low"],
        "n_train_high": fitted["n_high"],
        "preprocessing_seconds": preprocessing_seconds,
        "fit_seconds": fitted["seconds"],
        "test_metrics": metrics,
        "train_metrics": train_metrics,
        "classification": cls,
        "by_band": band_table(pred),
        "train_by_band": band_table(pred_train),
        "per_borough": borough_table(pred),
        "model_dir": str(root),
    }
    FINAL_JSON.write_text(json.dumps(result, indent=2), encoding="utf-8")

    pdf = add_band(pred).select(
        cfg.TARGET, "prediction", "residual", "abs_error", "price_band",
        "borough_name", "is_high", "class_prediction",
    ).toPandas()
    _figures(pdf)

    b = result["by_band"]
    lines = [
        "# Two-Stage Model — Final Test Evaluation",
        "",
        f"Generated (UTC): {result['generated_utc']}",
        "",
        f"- Ambang: {THRESHOLD:,.0f} USD; train {n_train:,} baris "
        f"({fitted['n_low']:,} low / {fitted['n_high']:,} high), test {n_test:,} baris.",
        f"- Klasifikasi: AUC {cls['auc']:.4f}, akurasi {cls['accuracy']:.4f}.",
        f"- Waktu: preprocessing {preprocessing_seconds:.1f}s; classifier "
        f"{fitted['seconds']['classifier']:.1f}s; regressor low "
        f"{fitted['seconds']['low_regressor']:.1f}s; high "
        f"{fitted['seconds']['high_regressor']:.1f}s.",
        "",
        "## Metrik test",
        "",
        "| metrik | test | train |",
        "| --- | --- | --- |",
        *[
            f"| {k.upper()} | {metrics[k]:,.4f} | {train_metrics[k]:,.4f} |"
            for k in ("mae", "rmse", "r2", "mape")
        ],
        f"| median AE (USD) | {metrics['median_ae']:,.0f} | {train_metrics['median_ae']:,.0f} |",
        "",
        "## MAE per segmen harga (test)",
        "",
        "| segmen | n | MAE | median AE |",
        "| --- | --- | --- | --- |",
        *[f"| {k} | {v['n']} | {v['mae']:,.0f} | {v['median_ae']:,.0f} |" for k, v in b.items()],
        "",
        "## MAE per borough (test)",
        "",
        "| borough | n | MAE | RMSE |",
        "| --- | --- | --- | --- |",
        *[
            f"| {k} | {v['n']} | {v['mae']:,.0f} | {v['rmse']:,.0f} |"
            for k, v in result["per_borough"].items()
        ],
        "",
        "## Artefak",
        f"- Pipeline: `{root / 'preprocessor'}`",
        f"- Classifier: `{root / 'classifier'}`",
        f"- Regressor low: `{root / 'regressor_low'}`",
        f"- Regressor high: `{root / 'regressor_high'}`",
        f"- Prediksi test: `{PRED_PATH}`",
        "",
        "## Catatan",
        "- Test dievaluasi sekali setelah konfigurasi dua tahap dibekukan dari validation.",
        "- Prediksi akhir memakai nilai harapan p(high)*high + (1-p)*low, bukan label keras.",
        "",
    ]
    (cfg.REPORTS_DIR / "two_stage_evaluation.md").write_text(
        "\n".join(lines), encoding="utf-8"
    )
    print("\n".join(lines))


def mode_reload(spark) -> None:
    """Muat ulang keempat artefak dari disk dan prediksi 5 baris test."""
    from pyspark.ml import PipelineModel
    from xgboost.spark import SparkXGBClassifierModel, SparkXGBRegressorModel

    root = cfg.TWO_STAGE_MODEL_DIR
    fitted = {
        "classifier": SparkXGBClassifierModel.load(cfg.local_uri(root / "classifier")),
        "low_model": SparkXGBRegressorModel.load(cfg.local_uri(root / "regressor_low")),
        "high_model": SparkXGBRegressorModel.load(cfg.local_uri(root / "regressor_high")),
    }
    pipe_model = PipelineModel.load(cfg.local_uri(root / "preprocessor"))
    sample = (
        spark.read.parquet(
            cfg.local_uri(cfg.VALIDATED_DIR / "nyc_housing_validated.parquet")
        )
        .filter(F.col(cfg.SPLIT_COL) == "test")
        .limit(5)
    )
    rows = predict(fitted, pipe_model.transform(sample)).select(
        cfg.TARGET, "prediction", "class_probability"
    ).collect()
    check = {
        "rows": len(rows),
        "predictions": [
            {
                "actual": float(r[cfg.TARGET]),
                "prediction": float(r["prediction"]),
                "p_high": float(r["class_probability"][1]),
            }
            for r in rows
        ],
    }
    result = json.loads(FINAL_JSON.read_text(encoding="utf-8"))
    result["reload_check"] = check
    FINAL_JSON.write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(json.dumps(check, indent=2))


def main() -> int:
    ensure_dirs()
    ap = argparse.ArgumentParser()
    ap.add_argument(
        "--mode", required=True, choices=["validation", "final", "reload-check"]
    )
    args = ap.parse_args()
    spark = get_spark(f"NYCPropertyTwoStage-{args.mode}")
    if args.mode == "validation":
        mode_validation(spark)
    elif args.mode == "final":
        mode_final(spark)
    else:
        mode_reload(spark)
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
