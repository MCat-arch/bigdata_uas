"""Validasi input dataset model-ready (plan bagian 2.4).

Dijalankan: python src/preparation/validate_input.py
Output:
  - data/interim/validated/nyc_housing_validated.parquet
  - results/reports/input_validation.json
  - results/reports/input_validation.md
"""
import hashlib
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

# Jalankan sebagai skrip: src/ ada di sys.path agar paket core bisa diimpor.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from core import config as cfg
from core.config import ensure_dirs
from core.spark_session import get_spark, spark_config_report

INPUT_SCHEMA = StructType(
    [
        StructField("gross_square_feet", DoubleType(), True),
        StructField("numfloors", DoubleType(), True),
        StructField("property_age", DoubleType(), True),
        StructField("lotarea", DoubleType(), True),
        StructField("zip_price_index_oof", DoubleType(), True),
        StructField("dist_midtown_km", DoubleType(), True),
        StructField("dist_wall_street_km", DoubleType(), True),
        StructField("borough_name", StringType(), True),
        StructField("family_type", StringType(), True),
        StructField("sale_price", LongType(), True),
        StructField("data_split", StringType(), True),
    ]
)


def sha256(path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def describe(df, cols):
    """Statistik deskriptif ringkas per kolom numerik."""
    out = {}
    for c in cols:
        q = df.approxQuantile(c, [0.0, 0.25, 0.5, 0.75, 1.0], 0.001)
        agg = df.select(
            F.count(c).alias("n"),
            F.mean(c).alias("mean"),
            F.stddev(c).alias("std"),
        ).first()
        out[c] = {
            "count": agg["n"],
            "mean": round(agg["mean"], 4) if agg["mean"] is not None else None,
            "std": round(agg["std"], 4) if agg["std"] is not None else None,
            "min": q[0],
            "q25": q[1],
            "median": q[2],
            "q75": q[3],
            "max": q[4],
        }
    return out


def main() -> int:
    ensure_dirs()
    spark = get_spark("NYCPropertyValidation")
    report = {"generated_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
              "spark": spark_config_report(spark)}
    problems: list[str] = []
    warnings: list[str] = []

    # 1. File ada dan terbaca
    path = cfg.INPUT_CSV
    if not path.exists():
        print(f"STOP: input tidak ditemukan: {path}")
        return 1
    report["input_file"] = {
        "path": str(path),
        "size_bytes": path.stat().st_size,
        "sha256": sha256(path),
    }
    print(f"input: {path} ({path.stat().st_size} bytes) sha256={report['input_file']['sha256']}")

    df = (
        spark.read.option("header", True)
        .option("encoding", "UTF-8")
        .schema(INPUT_SCHEMA)
        .csv(cfg.local_uri(path))
    )

    # 2. Kolom wajib
    actual_cols = df.columns
    missing_cols = [c for c in cfg.EXPECTED_COLUMNS if c not in actual_cols]
    extra_cols = [c for c in actual_cols if c not in cfg.EXPECTED_COLUMNS]
    report["columns"] = {"actual": actual_cols, "missing": missing_cols, "extra": extra_cols}
    if missing_cols:
        problems.append(f"kolom wajib hilang: {missing_cols}")

    # 3. Row/column count + 4. schema
    n_rows = df.count()
    report["shape"] = {"rows": n_rows, "columns": len(actual_cols)}
    report["schema"] = {f.name: f.dataType.simpleString() for f in df.schema.fields}
    print(f"shape: {n_rows} rows x {len(actual_cols)} cols")

    # 5. Missing per kolom
    missing = df.select(
        [F.sum(F.when(F.col(c).isNull() | (F.trim(F.col(c).cast("string")) == ""), 1).otherwise(0)).alias(c)
         for c in actual_cols]
    ).first().asDict()
    report["missing_values"] = missing

    # 6. Duplikasi baris penuh
    n_distinct = df.distinct().count()
    dup_groups = df.groupBy(actual_cols).count().filter(F.col("count") > 1)
    dup_rows = dup_groups.agg(F.sum(F.col("count") - 1)).first()[0] or 0
    dup_split = (
        dup_groups.select("data_split", "count").groupBy("data_split").sum("count").collect()
    )
    report["duplicates"] = {
        "distinct_rows": n_distinct,
        "duplicate_rows_beyond_first": int(dup_rows),
        "duplicate_groups_by_split": {r["data_split"]: r["sum(count)"] for r in dup_split},
    }
    if dup_rows:
        warnings.append(f"{dup_rows} baris duplikat penuh; semua berada di dalam split yang sama")

    # 7. Distribusi split
    split_counts = {r["data_split"]: r["count"] for r in
                    df.groupBy("data_split").count().collect()}
    report["split_distribution"] = split_counts
    if set(split_counts) - {"train", "test"}:
        problems.append(f"nilai data_split tidak dikenal: {sorted(set(split_counts) - {'train','test'})}")
    if len(split_counts) < 2:
        problems.append("data_split tidak memuat train dan test")

    # 8. Nilai unik family_type
    fam_raw = {r["family_type"]: r["count"] for r in
               df.groupBy("family_type").count().collect()}
    fam_mapped = df.withColumn("family_type_code", F.col("family_type"))
    unknown_fam = [k for k in fam_raw if k not in cfg.FAMILY_TYPE_MAP]
    report["family_type"] = {
        "raw_values": fam_raw,
        "mapping": cfg.FAMILY_TYPE_MAP,
        "unknown_values": unknown_fam,
    }
    if unknown_fam:
        problems.append(f"family_type di luar mapping: {unknown_fam}")

    # 9. sale_price numerik & positif
    price_stats = df.select(
        F.min("sale_price").alias("min"),
        F.max("sale_price").alias("max"),
        F.mean("sale_price").alias("mean"),
        F.sum(F.when(F.col("sale_price").isNull(), 1).otherwise(0)).alias("null"),
        F.sum(F.when(F.col("sale_price") <= 0, 1).otherwise(0)).alias("non_positive"),
    ).first().asDict()
    price_stats = {k: (float(v) if v is not None else None) for k, v in price_stats.items()}
    report["sale_price"] = price_stats
    if price_stats["null"]:
        problems.append(f"target null: {price_stats['null']} baris")
    if price_stats["non_positive"]:
        problems.append(f"target <= 0: {price_stats['non_positive']} baris")

    # 10. Statistik deskriptif fitur numerik
    report["numeric_describe"] = describe(df, cfg.NUMERIC_FEATURES[:7] + ["sale_price"])

    # 11. Kategori borough
    report["borough_name"] = {r["borough_name"]: r["count"] for r in
                              df.groupBy("borough_name").count().collect()}
    report["borough_by_split"] = {
        f"{r['borough_name']}|{r['data_split']}": r["count"]
        for r in df.groupBy("borough_name", "data_split").count().collect()
    }

    # 12. Nilai ekstrem/invalid untuk review (tidak dihapus)
    invalid = {}
    for c in ["gross_square_feet", "lotarea", "numfloors", "property_age"]:
        n_neg = df.filter(F.col(c) <= 0).count()
        if n_neg:
            invalid[c] = {"non_positive": n_neg}
    invalid["property_age_over_300"] = df.filter(F.col("property_age") > 300).count()
    invalid["gross_sqft_over_10000"] = df.filter(F.col("gross_square_feet") > 10000).count()
    invalid["lotarea_over_100000"] = df.filter(F.col("lotarea") > 100000).count()
    report["extreme_values"] = invalid
    if any(isinstance(v, dict) for v in invalid.values()):
        warnings.append("terdapat nilai non-positif pada fitur luas/lantai; dipertahankan, hanya dilaporkan")

    # 13. Identifier pendukung (ZIP/BBL) — ketersediaan
    id_like = [c for c in actual_cols if any(tok in c.lower() for tok in ("zip", "bbl", "bin", "block", "address", "date"))]
    report["identifier_columns"] = id_like
    report["identifier_note"] = (
        "Tidak ada kolom ZIP mentah/BBL/tanggal transaksi; zip_price_index_oof hanya tersedia "
        "sebagai skor yang sudah dihitung. Skema OOF tidak dapat dihitung ulang dari file ini."
    )

    # ---- turunan tervalidasi: family_type ordinal + kolom bantu
    validated = df
    for raw, code in cfg.FAMILY_TYPE_MAP.items():
        validated = validated.withColumn(
            "family_type",
            F.when(F.col("family_type") == raw, F.lit(code)).otherwise(F.col("family_type")),
        )
    validated = validated.withColumn("family_type", F.col("family_type").cast("int"))
    validated = validated.withColumn("sale_price", F.col("sale_price").cast("double"))

    out_path = cfg.VALIDATED_DIR / "nyc_housing_validated.parquet"
    (
        validated.repartition(1)
        .write.mode("overwrite")
        .parquet(cfg.local_uri(out_path))
    )
    report["validated_output"] = str(out_path)
    print(f"written: {out_path}")

    # ---- simpulkan status
    report["problems"] = problems
    report["warnings"] = warnings
    report["status"] = "PASS" if not problems else "FAIL"
    (cfg.REPORTS_DIR / "input_validation.json").write_text(
        json.dumps(report, indent=2, default=str), encoding="utf-8"
    )

    # ---- laporan markdown
    md = [
        "# Input Validation Report",
        "",
        f"Generated (UTC): {report['generated_utc']}",
        f"Status: **{report['status']}**",
        "",
        "## File",
        f"- Path: `{report['input_file']['path']}`",
        f"- Size: {report['input_file']['size_bytes']:,} bytes",
        f"- SHA256: `{report['input_file']['sha256']}`",
        f"- Shape: {n_rows:,} baris x {len(actual_cols)} kolom",
        "",
        "## Schema aktual",
        "",
        "| kolom | tipe |",
        "| --- | --- |",
        *[f"| {k} | {v} |" for k, v in report["schema"].items()],
        "",
        "## Missing values",
        "",
        "| kolom | kosong |",
        "| --- | --- |",
        *[f"| {k} | {v} |" for k, v in missing.items()],
        "",
        "## Split",
        "",
        "| split | baris |",
        "| --- | --- |",
        *[f"| {k} | {v:,} |" for k, v in split_counts.items()],
        "",
        "## family_type",
        "",
        "| nilai mentah | jumlah | mapping ordinal |",
        "| --- | --- | --- |",
        *[f"| {k} | {v:,} | {cfg.FAMILY_TYPE_MAP.get(k, 'TIDAK DIKENAL')} |" for k, v in fam_raw.items()],
        "",
        f"Duplikasi baris penuh: {report['duplicates']['duplicate_rows_beyond_first']} "
        f"(grup per split: {report['duplicates']['duplicate_groups_by_split']})",
        "",
        "## Target sale_price (USD)",
        "",
        f"min {price_stats['min']:,.0f} | max {price_stats['max']:,.0f} | mean {price_stats['mean']:,.0f} | "
        f"null {price_stats['null']} | non-positif {price_stats['non_positive']}",
        "",
        "## Statistik deskriptif",
        "",
        "| fitur | n | mean | std | min | q25 | median | q75 | max |",
        "| --- | --- | --- | --- | --- | --- | --- | --- | --- |",
        *[
            f"| {c} | {s['count']} | {s['mean']} | {s['std']} | {s['min']:.2f} | {s['q25']:.2f} | "
            f"{s['median']:.2f} | {s['q75']:.2f} | {s['max']:.2f} |"
            for c, s in report["numeric_describe"].items()
        ],
        "",
        "## Borough",
        "",
        "| borough | baris |",
        "| --- | --- |",
        *[f"| {k} | {v:,} |" for k, v in report["borough_name"].items()],
        "",
        "## Nilai ekstrem (dipertahankan, hanya dilaporkan)",
        "",
        *[f"- {k}: {v}" for k, v in invalid.items()],
        "",
        "## Identifier",
        f"- Kolom mirip identifier: {id_like or 'tidak ada'}",
        f"- {report['identifier_note']}",
        "",
        "## Temuan",
        *([f"- MASALAH: {p}" for p in problems] or ["- Tidak ada masalah yang menggagalkan validasi."]),
        *([f"- PERINGATAN: {w}" for w in warnings] or []),
        "",
    ]
    (cfg.REPORTS_DIR / "input_validation.md").write_text("\n".join(md), encoding="utf-8")
    print("\n".join(md))
    spark.stop()
    return 0 if not problems else 2


if __name__ == "__main__":
    sys.exit(main())
