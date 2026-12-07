#!/usr/bin/env bash
set -x
cd /mnt/d/nyc-property-xgboost
ls -lh data/input/
/root/venv-nyc/bin/python - <<'PY' 2>&1 | grep -v -E "WARN|INFO|log4j|setLogLevel"
import os, sys
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
from pyspark.sql import SparkSession
spark = SparkSession.builder.appName("InputCheck").master("local[*]") \
    .config("spark.ui.showConsoleProgress", "false").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
df = spark.read.option("header", True).option("inferSchema", True) \
    .csv("data/input/nyc_housing_model_ready.csv")
print("rows:", df.count(), "| cols:", len(df.columns))
df.printSchema()
spark.stop()
PY
