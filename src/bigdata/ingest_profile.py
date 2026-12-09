"""Tahap 2: ingestion dan profiling kedua sumber dari HDFS.

Semua kolom dibaca sebagai string (inferSchema=False) agar identifier seperti
BBL/block/lot tidak kehilangan nol di depan. Konversi numerik dilakukan eksplisit
pada tahap cleaning, dan setiap nilai yang gagal diparsing dihitung.
"""
import json
import time

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from . import config as cfg

SALES_COLUMNS = [
    "borough", "neighborhood", "building_class_category",
    "tax_class_as_of_final_roll", "block", "lot", "ease_ment",
    "building_class_as_of_final", "address", "apartment_number", "zip_code",
    "residential_units", "commercial_units", "total_units",
    "land_square_feet", "gross_square_feet", "year_built",
    "tax_class_at_time_of_sale", "building_class_at_time_of", "sale_price",
    "sale_date", "latitude", "longitude", "community_board",
    "council_district", "bin", "bbl", "census_tract_2020", "nta",
]

SALES_SCHEMA = StructType([StructField(c, StringType(), True) for c in SALES_COLUMNS])


def read_sales(spark: SparkSession) -> DataFrame:
    return (
        spark.read.option("header", True).option("inferSchema", False)
        .schema(SALES_SCHEMA)
        .csv(cfg.HDFS_RAW_SALES)
        .withColumn("row_order", F.monotonically_increasing_id())
    )


def read_pluto(spark: SparkSession) -> DataFrame:
    df = (
        spark.read.option("header", True).option("inferSchema", False)
        # PLUTO memakai kutip ganda standar CSV ("" di dalam field); escape '"'
        # diperlukan agar identik dengan pembacaan pandas.
        .option("escape", '"')
        .csv(cfg.HDFS_RAW_PLUTO)
    )
    missing = [c for c in cfg.PLUTO_WANTED if c not in df.columns]
    if missing:
        raise RuntimeError(f"Kolom PLUTO tidak ditemukan: {missing}")
    for c in cfg.PLUTO_WANTED:
        df = df.withColumnRenamed(c, c)
    return df.select([F.col(c).cast("string") for c in cfg.PLUTO_WANTED])


def _numeric_profile(df: DataFrame, cols: list[str]) -> dict:
    out = {}
    for c in cols:
        if c not in df.columns:
            continue
        s = df.select(
            F.count(F.when(F.col(c).isNotNull() & (F.trim(F.col(c)) != ""), 1)).alias("n"),
            F.count(F.when(
                F.col(c).isNotNull() & (F.trim(F.col(c)) != "") &
                F.col(c).cast("double").isNull(), 1)).alias("bad"),
        ).first()
        out[c] = {"non_null": s["n"], "cast_failures": s["bad"]}
    return out


def profile(df: DataFrame, name: str, numeric_cols: list[str]) -> dict:
    t0 = time.time()
    rows = df.count()
    cols = df.columns
    nulls = df.select([
        F.count(F.when(F.col(c).isNull() | (F.trim(F.col(c).cast("string")) == ""), 1)).alias(c)
        for c in cols
    ]).first().asDict()
    dup_rows = rows - df.dropDuplicates().count()
    result = {
        "dataset": name,
        "rows": rows,
        "columns": len(cols),
        "column_names": cols,
        "duplicate_full_rows": dup_rows,
        "null_counts": nulls,
        "null_percent": {c: round(100 * nulls[c] / rows, 2) for c in cols},
        "numeric_parse": _numeric_profile(df, numeric_cols),
        "elapsed_sec": round(time.time() - t0, 2),
    }
    return result


def key_uniqueness(df: DataFrame, key: str) -> dict:
    agg = df.select(
        F.count("*").alias("rows"),
        F.countDistinct(key).alias("distinct_keys"),
        F.count(F.when(F.col(key).isNull(), 1)).alias("null_keys"),
    ).first()
    return {
        "key": key,
        "rows": agg["rows"],
        "distinct_keys": agg["distinct_keys"],
        "duplicate_keys": agg["rows"] - agg["distinct_keys"] - agg["null_keys"],
        "null_keys": agg["null_keys"],
    }


def run(spark: SparkSession) -> dict:
    cfg.ensure_dirs()
    sales = read_sales(spark)
    pluto = read_pluto(spark)

    sales_prof = profile(sales, "property_sales_2025", cfg.SALES_NUMERIC)
    pluto_prof = profile(pluto, "pluto_26v2", cfg.PLUTO_NUMERIC)
    sales_key = key_uniqueness(
        sales.withColumn("bbl_norm", F.regexp_replace(F.regexp_replace("bbl", r"\.0+$", ""), r"\D", "")),
        "bbl_norm",
    )
    pluto_key = key_uniqueness(
        pluto.withColumn("bbl_norm", F.lpad(
            F.regexp_replace(F.regexp_replace("BBL", r"\.0+$", ""), r"\D", ""), 10, "0")),
        "bbl_norm",
    )

    # Deskriptif numerik sumber.
    sales_desc = {
        c: {k: v for k, v in row.asDict().items()}
        for c in ["sale_price", "gross_square_feet"]
        for row in [sales.select(
            F.avg(F.regexp_replace(F.col(c), r"[,$\s]", "").cast("double")).alias("mean"),
            F.min(F.regexp_replace(F.col(c), r"[,$\s]", "").cast("double")).alias("min"),
            F.max(F.regexp_replace(F.col(c), r"[,$\s]", "").cast("double")).alias("max"),
        ).first()]
    }

    # Staging Parquet di HDFS (data mentah terpangkas, masih string).
    sales.write.mode("overwrite").parquet(cfg.HDFS_STAGING_SALES)
    pluto.write.mode("overwrite").parquet(cfg.HDFS_STAGING_PLUTO)

    report = {
        "sales": sales_prof,
        "pluto": pluto_prof,
        "sales_key_uniqueness": sales_key,
        "pluto_key_uniqueness": pluto_key,
        "sales_descriptive": sales_desc,
    }
    with open(cfg.REPORTS_DIR / "profiling.json", "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2)

    lines = [
        "# Profiling Data (Spark, sumber HDFS)",
        "",
        f"- Property Sales: **{sales_prof['rows']:,} baris**, {sales_prof['columns']} kolom; "
        f"duplikat baris penuh {sales_prof['duplicate_full_rows']:,}.",
        f"- PLUTO: **{pluto_prof['rows']:,} baris**, {pluto_prof['columns']} kolom proyeksi; "
        f"duplikat baris penuh {pluto_prof['duplicate_full_rows']:,}.",
        f"- BBL Property Sales: {sales_key['distinct_keys']:,} unik dari {sales_key['rows']:,} baris "
        f"({sales_key['duplicate_keys']:,} BBL berulang karena properti bisa terjual >1 kali).",
        f"- BBL PLUTO: {pluto_key['distinct_keys']:,} unik dari {pluto_key['rows']:,} baris.",
        "",
        "## Nilai gagal dikonversi (kolom numerik)",
        "",
        "| dataset | kolom | non-null | gagal cast |",
        "|---|---|---|---|",
    ]
    for ds, prof in [("sales", sales_prof), ("pluto", pluto_prof)]:
        for c, v in prof["numeric_parse"].items():
            if v["cast_failures"]:
                lines.append(f"| {ds} | {c} | {v['non_null']:,} | {v['cast_failures']:,} |")
    lines += ["", "Kolom tanpa baris di atas berarti seluruh nilai non-null berhasil dikonversi."]
    (cfg.REPORTS_DIR / "profiling.md").write_text("\n".join(lines), encoding="utf-8")
    return report
