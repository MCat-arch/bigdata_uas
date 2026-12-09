"""Tahap 3A: pembersihan NYC Property Sales di Spark.

Mengikuti aturan yang sama dengan ETL referensi (Notebook 1_3): trim, filter
tahun 2025, kategori 1/2/3 family, ambang harga, flag outlier log-IQR,
resolusi BBL bentukan vs bawaan memakai PLUTO, deduplikasi, dan normalisasi
nilai 0/tahun tidak masuk akal.
"""
import json
import time

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from . import config as cfg


def _trim_all(df: DataFrame) -> DataFrame:
    # row_order adalah helper numerik; jangan di-trim/cast ke string.
    return df.select([
        F.col(c) if c == "row_order" else F.trim(F.col(c)).alias(c)
        for c in df.columns
    ])


def _norm_addr(col: str):
    c = F.upper(F.regexp_replace(F.col(col), r"[^A-Z0-9 ]", ""))
    return F.trim(F.regexp_replace(c, r"\s+", " "))


def _pluto_lookup(pluto: DataFrame) -> DataFrame:
    pbbl = F.lpad(
        F.regexp_replace(F.regexp_replace(F.col("BBL"), r"\.0+$", ""), r"\D", ""),
        10, "0",
    )
    return (
        pluto.select(pbbl.alias("pbbl"), _norm_addr("address").alias("paddr"))
        .dropDuplicates(["pbbl"])
    )


def clean(sales: DataFrame, pluto: DataFrame) -> tuple[DataFrame, dict]:
    t0 = time.time()
    log: dict = {}
    steps: list[dict] = []

    def track(name: str, df: DataFrame, prev: int) -> int:
        n = df.count()
        steps.append({"tahap": name, "dihapus": prev - n, "sisa": n})
        return n

    s = _trim_all(sales)
    prev = track("Data mentah Property Sales", s, s.count())

    s = s.withColumn("sale_date_parsed", F.to_date(F.substring("sale_date", 1, 10)))
    log["sale_date_invalid"] = s.filter(
        F.col("sale_date").isNotNull() & (F.col("sale_date") != "") &
        F.col("sale_date_parsed").isNull()
    ).count()
    s = s.filter(
        (F.col("sale_date_parsed") >= F.lit("2025-01-01")) &
        (F.col("sale_date_parsed") <= F.lit("2025-12-31"))
    ).withColumn("sale_date", F.col("sale_date_parsed")).drop("sale_date_parsed")
    prev = track("Filter tanggal 1 Jan - 31 Des 2025", s, prev)

    fam = F.regexp_extract(F.upper(F.col("building_class_category")),
                           r"\b(ONE|TWO|THREE)\s+FAMILY", 1)
    s = s.withColumn("family_type", fam)
    s = s.filter(F.col("family_type") != "").withColumn(
        "family_type",
        F.when(F.col("family_type") == "ONE", "1 Family")
        .when(F.col("family_type") == "TWO", "2 Family")
        .otherwise("3 Family"),
    )
    prev = track("Filter kategori 1/2/3 family", s, prev)

    s = s.withColumn("sale_price_num",
                     F.regexp_replace(F.col("sale_price"), r"[,$\s]", "").cast("double"))
    log["price_missing"] = s.filter(F.col("sale_price_num").isNull()).count()
    log["price_zero_neg"] = s.filter(F.col("sale_price_num") <= 0).count()
    log["price_below_threshold"] = s.filter(
        (F.col("sale_price_num") > 0) & (F.col("sale_price_num") < cfg.MIN_PRICE)
    ).count()
    s = s.filter(F.col("sale_price_num") >= cfg.MIN_PRICE)
    prev = track(f"Hapus harga kosong / <= 0 / < {cfg.MIN_PRICE:,}", s, prev)

    q = s.select(
        F.percentile(F.log10("sale_price_num"), 0.25).alias("q1"),
        F.percentile(F.log10("sale_price_num"), 0.75).alias("q3"),
    ).first()
    iqr = q["q3"] - q["q1"]
    lo, hi = q["q1"] - 1.5 * iqr, q["q3"] + 1.5 * iqr
    s = s.withColumn(
        "price_outlier_flag",
        F.when((F.log10("sale_price_num") < lo) | (F.log10("sale_price_num") > hi), 1)
        .otherwise(0).cast("int"),
    )
    log["price_outlier_flagged"] = s.filter(F.col("price_outlier_flag") == 1).count()
    log["price_outlier_range"] = [round(10 ** lo), round(10 ** hi)]
    s = s.withColumn("sale_price", F.col("sale_price_num").cast("long")).drop("sale_price_num")

    # --- BBL bentukan: borough(1) + block(5) + lot(4)
    b = F.upper(F.col("borough"))
    boro_names = {"MANHATTAN": "1", "BRONX": "2", "BROOKLYN": "3",
                  "QUEENS": "4", "STATEN ISLAND": "5"}
    boro = F.when(b.rlike(r"^[1-5]$"), b)
    for name, code in boro_names.items():
        boro = boro.when(b == name, code)
    blk = F.col("block").cast("int")
    lot = F.col("lot").cast("int")
    ok = boro.isNotNull() & blk.isNotNull() & lot.isNotNull()
    built = F.when(
        ok,
        F.concat(boro, F.lpad(blk.cast("string"), 5, "0"), F.lpad(lot.cast("string"), 4, "0")),
    )

    given = F.regexp_replace(F.regexp_replace(F.col("bbl"), r"\.0+$", ""), r"\D", "")
    given = F.when(given == "0000000000", F.lit(None)).otherwise(F.lpad(given, 10, "0"))

    s = s.withColumn("borough_code", boro.cast("int")) \
         .withColumn("_built", built).withColumn("_given", given)
    both = F.col("_built").isNotNull() & F.col("_given").isNotNull()
    log["bbl_mismatch_built_vs_given"] = s.filter(both & (F.col("_built") != F.col("_given"))).count()

    # --- resolusi konflik: keberadaan di PLUTO + kecocokan alamat
    pl = _pluto_lookup(pluto)
    d = s.filter(both & (F.col("_built") != F.col("_given"))) \
         .select("_built", "_given", "address")
    d = d.join(pl.select(F.col("pbbl").alias("_pb"), F.col("paddr").alias("_pa_built")),
               d["_built"] == F.col("_pb"), "left").drop("_pb")
    d = d.join(pl.select(F.col("pbbl").alias("_pb"), F.col("paddr").alias("_pa_given")),
               d["_given"] == F.col("_pb"), "left").drop("_pb")
    d = d.withColumn("_addr", _norm_addr("address"))
    d = d.withColumn("_built_in", F.col("_pa_built").isNotNull()) \
         .withColumn("_given_in", F.col("_pa_given").isNotNull()) \
         .withColumn("_built_match", F.col("_addr") == F.col("_pa_built")) \
         .withColumn("_given_match", F.col("_addr") == F.col("_pa_given"))
    use_given = (
        (~F.col("_built_in") & F.col("_given_in")) |
        (F.col("_built_in") & F.col("_given_in") & F.col("_given_match") & ~F.col("_built_match"))
    )
    log["bbl_mismatch_total"] = d.count()
    log["bbl_mismatch_use_given"] = d.filter(use_given).count()

    # Terapkan keputusan pada baris yang cocok (built+given+address unik per kombinasi).
    decisions = d.filter(use_given).select("_built", "_given").distinct()
    s = s.join(decisions.withColumn("_use_given", F.lit(True)),
               on=["_built", "_given"], how="left")
    s = s.withColumn(
        "bbl",
        F.when(F.col("_use_given").isNotNull(), F.col("_given"))
        .otherwise(F.coalesce(F.col("_built"), F.col("_given"))),
    ).drop("_built", "_given", "_use_given")
    s = s.filter(F.col("bbl").rlike(r"^[1-5]\d{9}$"))
    prev = track("Hapus BBL tidak valid", s, prev)

    key = ["bbl", "sale_date", "sale_price", "address", "apartment_number"]
    log["dup_by_key"] = s.count() - s.dropDuplicates(key).count()
    s = s.dropDuplicates(key)
    prev = track("Hapus transaksi duplikat", s, prev)

    for c in ["land_square_feet", "gross_square_feet", "year_built",
              "residential_units", "commercial_units", "total_units",
              "latitude", "longitude", "community_board", "council_district",
              "bin", "census_tract_2020", "zip_code"]:
        if c in s.columns:
            s = s.withColumn(c, F.regexp_replace(F.col(c), ",", "").cast("double"))

    for c in ["land_square_feet", "gross_square_feet", "year_built"]:
        log[f"zero_to_nan_{c}"] = s.filter(F.col(c) == 0).count()
        s = s.withColumn(c, F.when(F.col(c) == 0, None).otherwise(F.col(c)))
    bad_year = (F.col("year_built") < 1700) | (F.col("year_built") > 2026)
    log["year_built_implausible"] = s.filter(bad_year).count()
    s = s.withColumn("year_built", F.when(bad_year, None).otherwise(F.col("year_built")))

    s = s.withColumn("price_outlier_flag", F.col("price_outlier_flag").cast("int"))
    # Stable sort seperti pandas sort_values('sale_date'): pertahankan urutan baris mentah.
    s = s.orderBy("sale_date", "row_order")

    log["steps"] = steps
    log["rows_final"] = s.count()
    log["elapsed_sec"] = round(time.time() - t0, 2)
    return s, log
