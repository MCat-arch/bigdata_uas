"""Jalankan EDA Big Data dari Parquet HDFS dan simpan laporan + grafik."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from bigdata import run_eda  # noqa: E402
from bigdata.spark_session import get_spark  # noqa: E402

spark = get_spark("NYCPropertyBigDataEDA")
try:
    report = run_eda.run(spark)
    print("EDA selesai:", report["rows"], "baris;", len(report["spearman"]), "fitur numerik")
finally:
    spark.stop()
