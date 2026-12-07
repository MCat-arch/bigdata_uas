#!/usr/bin/env bash
set -x
cd /mnt/d/nyc-property-xgboost
/root/venv-nyc/bin/python - <<'PY' 2>&1 | grep -v -E "WARN|INFO|log4j|setLogLevel|Task"
import os, sys
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
from pyspark.sql import SparkSession, functions as F
spark = SparkSession.builder.appName("PreparedCheck").master("local[*]") \
    .config("spark.ui.showConsoleProgress", "false").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
for name in ("train_core", "validation", "test"):
    df = spark.read.parquet(f"data/interim/prepared/{name}")
    print(name, "rows:", df.count())
df = spark.read.parquet("data/interim/prepared/train_core")
df.printSchema()
r = df.select("features", "sale_price", "borough_name").head()
print("feature vector size:", r["features"].size)
print("first row:", {"borough": r["borough_name"], "sale_price": r["sale_price"]})
print("features:", str(r["features"])[:160], "...")
spark.stop()
PY
