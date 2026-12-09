"""Smoke test pipeline Big Data: baca HDFS, cleaning, cetak hitungan kunci."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from bigdata import clean_pluto, clean_sales, ingest_profile  # noqa: E402
from bigdata.spark_session import get_spark  # noqa: E402

spark = get_spark("BigDataSmoke")
try:
    sales = ingest_profile.read_sales(spark)
    pluto = ingest_profile.read_pluto(spark)
    print("sales raw:", sales.count(), "pluto raw:", pluto.count())
    pc, plog = clean_pluto.clean(pluto)
    print("pluto clean:", pc.count(), {k: plog[k] for k in ("pluto_bbl_invalid", "pluto_dup_bbl_rows")})
    sc, slog = clean_sales.clean(sales, pluto)
    print("sales clean:", sc.count())
    print("steps:", slog["steps"])
    print("bbl mismatch:", slog["bbl_mismatch_built_vs_given"], "use_given:", slog["bbl_mismatch_use_given"])
    print("outlier:", slog["price_outlier_flagged"], slog["price_outlier_range"], "dup:", slog["dup_by_key"])
    print("columns:", len(sc.columns))
finally:
    spark.stop()
