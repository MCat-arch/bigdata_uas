"""SparkSession untuk pipeline Big Data yang membaca/menulis HDFS."""
import os
import sys

from pyspark.sql import SparkSession


def _java_home() -> str:
    return os.environ.get("JAVA_HOME", "/usr/lib/jvm/java-17-openjdk-amd64")


def get_spark(app_name: str = "NYCPropertyBigData") -> SparkSession:
    os.environ.setdefault("JAVA_HOME", _java_home())
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    spark = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .config("spark.pyspark.python", sys.executable)
        .config("spark.pyspark.driver.python", sys.executable)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.hadoop.fs.defaultFS", "hdfs://localhost:9000")
        .config("spark.hadoop.dfs.client.use.datanode.hostname", "false")
        .config("spark.hadoop.dfs.replication", "1")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def spark_config_report(spark: SparkSession) -> dict:
    sc = spark.sparkContext
    return {
        "spark_version": spark.version,
        "master": sc.master,
        "app_name": sc.appName,
        "default_parallelism": sc.defaultParallelism,
        "hadoop_fs": spark.conf.get("spark.hadoop.fs.defaultFS"),
    }
