"""Smoke test environment: SparkSession, VectorAssembler, SparkXGBRegressor mini-fit.

Dijalankan: python src/diagnostics/smoke_test.py
Output: results/logs/smoke_test.log + stdout
"""
import sys
import time
from pathlib import Path

# Jalankan sebagai skrip: src/ ada di sys.path agar paket core bisa diimpor.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.ml.feature import VectorAssembler
from pyspark.sql import functions as F

from core.config import LOGS_DIR, ensure_dirs
from core.spark_session import get_spark, spark_config_report


def main() -> int:
    ensure_dirs()
    log_lines = []

    def log(msg: str = "") -> None:
        print(msg)
        log_lines.append(str(msg))

    t0 = time.time()
    spark = get_spark("NYCPropertySmokeTest")
    log("== SparkSession ==")
    report = spark_config_report(spark)
    for key in ["spark_version", "master", "app_name", "default_parallelism",
                "spark.sql.shuffle.partitions", "spark.driver.memory"]:
        log(f"{key}: {report[key]}")

    # DataFrame sintetis
    rows = [(float(i), float(i % 7), float(i * 2 % 11), float(1000 + (i * 37) % 500)) for i in range(200)]
    df = spark.createDataFrame(rows, ["a", "b", "c", "sale_price"])
    df = VectorAssembler(inputCols=["a", "b", "c"], outputCol="features").transform(df)
    log(f"synthetic rows: {df.count()}")

    from xgboost.spark import SparkXGBRegressor

    log("SparkXGBRegressor imported OK")

    model = SparkXGBRegressor(
        features_col="features",
        label_col="sale_price",
        prediction_col="prediction",
        num_workers=2,
        n_estimators=10,
        max_depth=3,
        objective="reg:squarederror",
        verbosity=0,
        seed=42,
    )
    fit_start = time.time()
    fitted = model.fit(df)
    log(f"mini-fit OK in {time.time() - fit_start:.1f}s")

    pred = fitted.transform(df)
    pred.show(3)
    n = pred.count()
    log(f"predicted rows: {n}")
    log(f"TOTAL smoke test runtime: {time.time() - t0:.1f}s")

    LOGS_DIR.mkdir(parents=True, exist_ok=True)
    (LOGS_DIR / "smoke_test.log").write_text("\n".join(log_lines) + "\n", encoding="utf-8")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
