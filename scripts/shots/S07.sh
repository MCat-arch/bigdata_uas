#!/usr/bin/env bash
set -x
cd /mnt/d/nyc-property-xgboost
/root/venv-nyc/bin/python - <<'PY' 2>&1 | grep -v -E "WARN|INFO|log4j|setLogLevel"
import os, sys
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
from pyspark.sql import SparkSession, functions as F
spark = SparkSession.builder.appName("MissingCheck").master("local[*]") \
    .config("spark.ui.showConsoleProgress", "false").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
df = spark.read.option("header", True).option("inferSchema", True) \
    .csv("data/input/nyc_housing_model_ready.csv")
print("rows:", df.count(), "| distinct:", df.distinct().count())
row = df.select([F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(c)
                 for c in df.columns]).first().asDict()
print("missing per column:")
for k, v in row.items():
    if v:
        print("   %-22s %d" % (k, v))
dups = df.groupBy(df.columns).count().filter(F.col("count") > 1) \
    .agg(F.sum(F.col("count") - 1)).first()[0]
print("duplicate rows beyond first:", dups)
for r in df.groupBy("data_split").count().collect():
    print("split %-6s %d" % (r["data_split"], r["count"]))
for r in df.groupBy("family_type").count().collect():
    print("family_type %-10s %d" % (r["family_type"], r["count"]))
for r in df.groupBy("borough_name").count().collect():
    print("borough %-14s %d" % (r["borough_name"], r["count"]))
spark.stop()
PY
