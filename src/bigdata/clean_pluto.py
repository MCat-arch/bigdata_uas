"""Tahap 3A: pembersihan PLUTO 26v2 (26 kolom relevan)."""
import time

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from . import config as cfg


def clean(pluto: DataFrame) -> tuple[DataFrame, dict]:
    t0 = time.time()
    log: dict = {}

    p = pluto.select([F.trim(F.col(c)).alias(c) for c in cfg.PLUTO_WANTED])
    log["pluto_raw_rows"] = p.count()

    # Spark case-insensitive: rename BBL -> bbl dulu, lalu normalisasi in-place.
    p = p.withColumnRenamed("BBL", "bbl").withColumn(
        "bbl",
        F.lpad(F.regexp_replace(F.regexp_replace(F.col("bbl"), r"\.0+$", ""), r"\D", ""), 10, "0"),
    )
    valid = F.col("bbl").rlike(r"^[1-5]\d{9}$")
    log["pluto_bbl_invalid"] = p.filter(~valid).count()
    p = p.filter(valid)

    for c in cfg.PLUTO_NUMERIC:
        # Referensi memakai pd.to_numeric langsung tanpa menghapus pemisah ribuan;
        # nilai seperti "4,000" menjadi null. Perilaku itu direproduksi agar paritas
        # dengan data/clean terjaga (lihat laporan: 98,6% lotarea referensi null).
        p = p.withColumn(c, F.trim(F.col(c)).cast("double"))

    for c in ["lotarea", "bldgarea", "numfloors", "yearbuilt"]:
        log[f"pluto_zero_to_nan_{c}"] = p.filter(F.col(c) == 0).count()
        p = p.withColumn(c, F.when(F.col(c) == 0, None).otherwise(F.col(c)))
    bad = (F.col("yearbuilt") < 1700) | (F.col("yearbuilt") > 2026)
    log["pluto_yearbuilt_implausible"] = p.filter(bad).count()
    p = p.withColumn("yearbuilt", F.when(bad, None).otherwise(F.col("yearbuilt")))

    dup = p.groupBy("bbl").count().filter(F.col("count") > 1)
    log["pluto_dup_bbl_rows"] = dup.agg(F.sum("count")).first()[0] or 0
    log["pluto_dup_bbl_unique"] = dup.count()

    non_null = sum(F.when(F.col(c).isNotNull(), 1).otherwise(0) for c in p.columns if c != "bbl")
    w = Window.partitionBy("bbl").orderBy(F.col("_n").desc())
    p = p.withColumn("_n", non_null) \
         .withColumn("_rn", F.row_number().over(w)) \
         .filter(F.col("_rn") == 1) \
         .drop("_n", "_rn")

    log["pluto_clean_rows"] = p.count()
    log["elapsed_sec"] = round(time.time() - t0, 2)
    return p, log
