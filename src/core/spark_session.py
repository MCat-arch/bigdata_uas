"""Pembuatan SparkSession untuk proyek (local mode, bukan cluster)."""
import os
import sys
from pathlib import Path

# Jalankan sebagai skrip: src/ ada di sys.path agar paket core bisa diimpor.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import SparkSession

from core.config import (
    SPARK_APP_NAME,
    SPARK_DRIVER_MEMORY,
    SPARK_MASTER,
    SPARK_SEED,
    SPARK_SHUFFLE_PARTITIONS,
)


def _ensure_java_home() -> None:
    """Set JAVA_HOME bila belum ada, dengan mencari instalasi JDK lokal."""
    if os.environ.get("JAVA_HOME"):
        return
    candidates = [
        "/usr/lib/jvm/java-17-openjdk-amd64",
        "/usr/lib/jvm/default-java",
    ]
    for cand in candidates:
        if Path(cand, "bin", "java").exists():
            os.environ["JAVA_HOME"] = cand
            return


def get_spark(app_name: str = SPARK_APP_NAME, master: str = SPARK_MASTER) -> SparkSession:
    """Buat atau ambil SparkSession dengan konfigurasi tercatat."""
    _ensure_java_home()
    # Pastikan Python worker memakai interpreter venv yang sama (bukan python sistem).
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    spark = (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.driver.memory", SPARK_DRIVER_MEMORY)
        .config("spark.sql.shuffle.partitions", str(SPARK_SHUFFLE_PARTITIONS))
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .config("spark.sql.execution.arrow.maxRecordsPerBatch", "10000")
        .config("spark.pyspark.python", sys.executable)
        .config("spark.pyspark.driver.python", sys.executable)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.driver.extraJavaOptions", f"-Duser.timezone=UTC")
        .config("spark.executor.extraJavaOptions", f"-Duser.timezone=UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    spark.sparkContext.setLogLevel("WARN")
    return spark


def spark_config_report(spark: SparkSession) -> dict:
    """Ringkasan konfigurasi Spark yang benar-benar aktif."""
    sc = spark.sparkContext
    conf = {k: v for k, v in sc.getConf().getAll() if k.startswith("spark.")}
    return {
        "spark_version": spark.version,
        "master": sc.master,
        "app_name": sc.appName,
        "default_parallelism": sc.defaultParallelism,
        "spark.sql.shuffle.partitions": conf.get("spark.sql.shuffle.partitions"),
        "spark.driver.memory": conf.get("spark.driver.memory"),
        "spark.seed": SPARK_SEED,
        "spark_config": conf,
    }
