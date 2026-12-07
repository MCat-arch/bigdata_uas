#!/usr/bin/env bash
set -x
cd /mnt/d/nyc-property-xgboost
du -sh models/final_xgboost_spark models/final_preprocessing_pipeline data/output/predictions/test_predictions.parquet
ls data/output/predictions/test_predictions.parquet | head -n 4
/root/venv-nyc/bin/python - <<'PY' 2>&1 | grep -v -E "WARN|INFO|log4j|setLogLevel|Task"
import os, sys
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession
from xgboost.spark import SparkXGBRegressorModel
spark = SparkSession.builder.appName("ReloadCheck").master("local[*]") \
    .config("spark.ui.showConsoleProgress", "false").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
pipe = PipelineModel.load("models/final_preprocessing_pipeline")
model = SparkXGBRegressorModel.load("models/final_xgboost_spark")
df = spark.read.parquet("data/interim/validated/nyc_housing_validated.parquet") \
    .filter("data_split = 'test'").limit(3)
rows = model.transform(pipe.transform(df)).select("sale_price", "prediction").collect()
print("reload OK; 3 predictions on test rows:")
for r in rows:
    print(f"  actual {r['sale_price']:>12,.0f}  ->  predicted {r['prediction']:>12,.0f}")
spark.stop()
PY
