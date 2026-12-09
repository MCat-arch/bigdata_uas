"""Training XGBoost Spark: screening kandidat, random search, final fit.

Mode:
  python src/modeling/train_xgboost.py --mode candidate-screening
  python src/modeling/train_xgboost.py --mode tune
  python src/modeling/train_xgboost.py --mode final

Aturan: tuning hanya memakai train-core/validation; test hanya pada mode final.
"""
import argparse
import json
import math
import random
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

# Jalankan sebagai skrip: src/ ada di sys.path agar paket core bisa diimpor.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.sql import functions as F

from core import config as cfg
from core import preprocessing as prep
from core.config import ensure_dirs
from core.spark_session import get_spark, spark_config_report

TRIALS_JSON = cfg.REPORTS_DIR / "tuning_trials.json"
SCREENING_JSON = cfg.REPORTS_DIR / "candidate_screening.json"
FINAL_PARAMS_JSON = cfg.REPORTS_DIR / "final_params.json"


def make_estimator(params: dict):
    from xgboost.spark import SparkXGBRegressor

    return SparkXGBRegressor(
        features_col="features",
        label_col=cfg.TARGET,
        prediction_col="prediction",
        num_workers=4,
        objective=cfg.OBJECTIVE,
        seed=cfg.SEED,
        verbosity=0,
        **params,
    )


def evaluate(pred_df, metric_sets=("mae", "rmse", "r2")) -> dict:
    out = {}
    for m in metric_sets:
        ev = RegressionEvaluator(
            metricName=m, labelCol=cfg.TARGET, predictionCol="prediction"
        )
        out[m] = float(ev.evaluate(pred_df))
    mape_row = pred_df.select(
        F.mean(
            F.when(F.col(cfg.TARGET) != 0,
                   F.abs(F.col(cfg.TARGET) - F.col("prediction")) / F.col(cfg.TARGET))
        ).alias("mape")
    ).first()
    if mape_row["mape"] is not None:
        out["mape"] = float(mape_row["mape"])
    return out


def fit_and_score(train, evalset, params: dict) -> dict:
    est = make_estimator(params)
    t0 = time.time()
    model = est.fit(train)
    fit_seconds = time.time() - t0
    pred_val = model.transform(evalset)
    pred_train = model.transform(train)
    val_metrics = evaluate(pred_val)
    train_metrics = evaluate(pred_train)
    # materialisasi agar metrik benar-benar dihitung
    pred_val.count()
    return {
        "params": params,
        "fit_seconds": round(fit_seconds, 2),
        "validation": val_metrics,
        "train": train_metrics,
        "gap_mae": round(train_metrics["mae"] - val_metrics["mae"], 2),
        "model": model,
    }


def _row(r) -> dict:
    return {k: (round(v, 2) if isinstance(v, float) else v) for k, v in r.items()}


def mode_candidate_screening(spark) -> None:
    data = prep.fit_and_transform(spark)
    train, validation = data["train_core"].cache(), data["validation"].cache()
    results = []
    for name, params in cfg.SCREENING_CANDIDATES.items():
        print(f"[screening] {name} ...")
        res = fit_and_score(train, validation, params)
        rec = {
            "candidate": name,
            "params": params,
            "fit_seconds": res["fit_seconds"],
            **{f"val_{k}": v for k, v in res["validation"].items()},
            **{f"train_{k}": v for k, v in res["train"].items()},
            "gap_mae": res["gap_mae"],
        }
        results.append(rec)
        print(f"  val MAE {rec['val_mae']:,.0f} | RMSE {rec['val_rmse']:,.0f} | R2 {rec['val_r2']:.4f} | {rec['fit_seconds']}s")

    results.sort(key=lambda r: r["val_mae"])
    SCREENING_JSON.write_text(
        json.dumps(
            {
                "generated_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                "split": "train_core = fit, validation = evaluasi",
                "train_rows": data["counts"]["train_core"],
                "validation_rows": data["counts"]["validation"],
                "results": results,
                "best_by_val_mae": results[0]["candidate"],
            },
            indent=2,
        ),
        encoding="utf-8",
    )

    import csv

    out = cfg.EXPERIMENT_DIR / "candidate_screening.csv"
    with open(out, "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["candidate", "fit_seconds", "val_mae", "val_rmse", "val_r2",
                    "train_mae", "train_rmse", "train_r2", "gap_mae", "params_json"])
        for r in results:
            w.writerow([r["candidate"], r["fit_seconds"], r["val_mae"], r["val_rmse"],
                        r["val_r2"], r["train_mae"], r["train_rmse"], r["train_r2"],
                        r["gap_mae"], json.dumps(r["params"])])
    print(f"best: {results[0]['candidate']} (val MAE {results[0]['val_mae']:,.0f})")
    print(f"written: {out}")


def sample_params(rng: random.Random) -> dict:
    def rint(key):
        lo, hi = cfg.SEARCH_SPACE[key]
        return rng.randint(int(lo), int(hi))

    def runi(key):
        lo, hi = cfg.SEARCH_SPACE[key]
        return round(rng.uniform(lo, hi), 3)

    lr_lo, lr_hi = cfg.SEARCH_SPACE["learning_rate"]
    lr = round(math.exp(rng.uniform(math.log(lr_lo), math.log(lr_hi))), 4)
    return {
        "n_estimators": rint("n_estimators"),
        "max_depth": rint("max_depth"),
        "learning_rate": lr,
        "min_child_weight": rint("min_child_weight"),
        "subsample": runi("subsample"),
        "colsample_bytree": runi("colsample_bytree"),
        "gamma": runi("gamma"),
        "reg_alpha": runi("reg_alpha"),
        "reg_lambda": runi("reg_lambda"),
    }


def mode_tune(spark) -> None:
    data = prep.fit_and_transform(spark)
    train, validation = data["train_core"].cache(), data["validation"].cache()
    rng = random.Random(cfg.SEED)
    trials = []
    for i in range(cfg.N_RANDOM_TRIALS):
        params = sample_params(rng)
        print(f"[trial {i + 1}/{cfg.N_RANDOM_TRIALS}] {params}")
        res = fit_and_score(train, validation, params)
        rec = {
            "trial": i + 1,
            "params": params,
            "fit_seconds": res["fit_seconds"],
            "val_mae": res["validation"]["mae"],
            "val_rmse": res["validation"]["rmse"],
            "val_r2": res["validation"]["r2"],
            "train_mae": res["train"]["mae"],
            "gap_mae": res["gap_mae"],
        }
        trials.append(rec)
        print(f"  val MAE {rec['val_mae']:,.0f} | RMSE {rec['val_rmse']:,.0f} | {rec['fit_seconds']}s")

    best = min(trials, key=lambda t: t["val_mae"])
    TRIALS_JSON.write_text(
        json.dumps(
            {
                "generated_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                "search_space": {k: list(v) for k, v in cfg.SEARCH_SPACE.items()},
                "n_trials": cfg.N_RANDOM_TRIALS,
                "seed": cfg.SEED,
                "objective": "validation MAE (USD)",
                "trials": trials,
                "best": best,
            },
            indent=2,
        ),
        encoding="utf-8",
    )

    import csv

    out = cfg.EXPERIMENT_DIR / "random_search_trials.csv"
    with open(out, "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["trial", "val_mae", "val_rmse", "val_r2", "train_mae",
                    "gap_mae", "fit_seconds", "params_json"])
        for r in trials:
            w.writerow([r["trial"], r["val_mae"], r["val_rmse"], r["val_r2"],
                        r["train_mae"], r["gap_mae"], r["fit_seconds"],
                        json.dumps(r["params"])])
    print(f"best trial {best['trial']}: val MAE {best['val_mae']:,.0f}")
    print(f"written: {out}")


def _chosen_params() -> dict:
    """Parameter final: hasil tuning, kecuali tidak ada -> kandidat terbaik."""
    if TRIALS_JSON.exists():
        return json.loads(TRIALS_JSON.read_text(encoding="utf-8"))["best"]["params"]
    if SCREENING_JSON.exists():
        scr = json.loads(SCREENING_JSON.read_text(encoding="utf-8"))
        return scr["results"][0]["params"]
    raise SystemExit("Belum ada hasil tuning/screening; jalankan mode tune atau candidate-screening.")


def mode_final(spark) -> None:
    params = _chosen_params()
    print("final params:", json.dumps(params))

    df = prep.load_validated(spark)
    train_full = df.filter(F.col(cfg.SPLIT_COL) == "train").cache()
    test = df.filter(F.col(cfg.SPLIT_COL) == "test").cache()
    n_test = test.count()

    # Preprocessing final di-fit pada SELURUH training split (test tetap tidak disentuh).
    pipeline = prep.build_pipeline(cfg.NUMERIC_FEATURES)
    t_pre0 = time.time()
    pipe_model = pipeline.fit(train_full)
    train_p = pipe_model.transform(train_full).cache()
    test_p = pipe_model.transform(test).cache()
    n_train = train_p.count()
    test_p.count()
    preprocessing_seconds = time.time() - t_pre0

    est = make_estimator(params)
    t0 = time.time()
    model = est.fit(train_p)
    training_seconds = time.time() - t0

    pred = model.transform(test_p).cache()
    metrics = evaluate(pred)
    pred_train = model.transform(train_p)
    train_metrics = evaluate(pred_train)

    # simpan model + pipeline
    model.write().overwrite().save(cfg.local_uri(cfg.FINAL_MODEL_DIR))
    pipe_model.write().overwrite().save(
        cfg.local_uri(cfg.MODELS_DIR / "final_preprocessing_pipeline")
    )

    # predictions
    pred_out = (
        pred.withColumn("residual", F.col(cfg.TARGET) - F.col("prediction"))
        .withColumn("abs_error", F.abs(F.col("residual")))
        .withColumn("ape", F.when(F.col(cfg.TARGET) != 0,
                                  F.abs(F.col("residual")) / F.col(cfg.TARGET)))
        .select(cfg.SPLIT_COL, "borough_name", cfg.TARGET, "prediction",
                "residual", "abs_error", "ape")
        .repartition(1)
    )
    pred_path = cfg.PREDICTIONS_DIR / "test_predictions.parquet"
    pred_out.write.mode("overwrite").parquet(cfg.local_uri(pred_path))

    final_params = {
        "generated_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "params": params,
        "objective": cfg.OBJECTIVE,
        "features_col": "features",
        "label_col": cfg.TARGET,
        "num_workers": 4,
        "seed": cfg.SEED,
        "train_rows": n_train,
        "test_rows": n_test,
        "preprocessing_seconds": round(preprocessing_seconds, 2),
        "training_seconds": round(training_seconds, 2),
        "features": cfg.NUMERIC_FEATURES,
        "categorical": cfg.CATEGORICAL_FEATURES,
        "test_metrics": metrics,
        "train_metrics": train_metrics,
    }
    FINAL_PARAMS_JSON.write_text(json.dumps(final_params, indent=2), encoding="utf-8")
    (cfg.METRICS_DIR / "final_test_metrics.json").write_text(
        json.dumps(metrics, indent=2), encoding="utf-8"
    )

    md = [
        "# Final Model & Test Evaluation",
        "",
        f"Generated (UTC): {final_params['generated_utc']}",
        "",
        "## Konfigurasi final",
        f"- n_estimators: {params['n_estimators']}, max_depth: {params['max_depth']}, "
        f"learning_rate: {params['learning_rate']}",
        f"- min_child_weight: {params['min_child_weight']}, subsample: {params['subsample']}, "
        f"colsample_bytree: {params['colsample_bytree']}",
        f"- gamma: {params['gamma']}, reg_alpha: {params['reg_alpha']}, reg_lambda: {params['reg_lambda']}",
        f"- Objective: {cfg.OBJECTIVE}; seed {cfg.SEED}; num_workers 4 (local[*])",
        "",
        "## Data",
        f"- Train (fit penuh): {n_train:,} baris",
        f"- Test (evaluasi sekali): {n_test:,} baris",
        f"- Preprocessing: {preprocessing_seconds:.1f}s; training: {training_seconds:.1f}s",
        "",
        "## Metrik test",
        "",
        "| metrik | test | train |",
        "| --- | --- | --- |",
        *[f"| {k.upper()} | {metrics.get(k, float('nan')):,.4f} | {train_metrics.get(k, float('nan')):,.4f} |"
          for k in ("mae", "rmse", "r2", "mape")],
        "",
        f"Model: `{cfg.FINAL_MODEL_DIR}`",
        f"Pipeline: `{cfg.MODELS_DIR / 'final_preprocessing_pipeline'}`",
        f"Prediksi: `{pred_path}`",
        "",
    ]
    (cfg.REPORTS_DIR / "final_evaluation.md").write_text("\n".join(md), encoding="utf-8")
    print("\n".join(md))
    spark.stop()


def main() -> int:
    ensure_dirs()
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", required=True,
                    choices=["candidate-screening", "tune", "final"])
    args = ap.parse_args()

    spark = get_spark(f"NYCPropertyXGBoost-{args.mode}")
    (cfg.LOGS_DIR / f"spark_config_{args.mode}.json").write_text(
        json.dumps(spark_config_report(spark), indent=2), encoding="utf-8"
    )
    if args.mode == "candidate-screening":
        mode_candidate_screening(spark)
    elif args.mode == "tune":
        mode_tune(spark)
    else:
        mode_final(spark)
    if args.mode != "final":
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
