#!/usr/bin/env bash
set -x
cd /mnt/d/nyc-property-xgboost
/root/venv-nyc/bin/python - <<'PY'
import os, sys
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
from pyspark.sql import SparkSession

spark = (SparkSession.builder.appName("NYCPropertySparkCheck").master("local[*]")
         .config("spark.ui.showConsoleProgress", "false").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
print("Spark version      :", spark.version)
print("Master             :", spark.sparkContext.master)
print("App name           :", spark.sparkContext.appName)
print("Default parallelism:", spark.sparkContext.defaultParallelism)
df = spark.createDataFrame([(1, "a"), (2, "b"), (3, "c")], ["id", "label"])
print("Synthetic rows     :", df.count())
spark.stop()
print("SparkSession OK")
PY
