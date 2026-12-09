"""Tahap 3B: integrasi Sales x PLUTO memakai BBL (LEFT JOIN many-to-one)."""
import time

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

CLASH = ["address", "borough", "latitude", "longitude"]


def integrate(sales: DataFrame, pluto: DataFrame) -> tuple[DataFrame, dict]:
    t0 = time.time()
    log: dict = {}
    before = sales.count()

    pl = pluto.withColumn("pluto_bbl", F.col("bbl"))
    for c in CLASH:
        pl = pl.withColumnRenamed(c, f"{c}_pluto")

    merged = sales.join(pl, on="bbl", how="left")
    merged = merged.orderBy("sale_date", "row_order")
    merged = merged.withColumn(
        "pluto_matched", F.when(F.col("pluto_bbl").isNotNull(), 1).otherwise(0)
    ).drop("pluto_bbl")

    after = merged.count()
    if after != before:
        raise RuntimeError(f"Row explosion: sebelum {before}, sesudah {after}")

    matched = merged.filter(F.col("pluto_matched") == 1).count()
    log.update({
        "join_total": before,
        "join_after": after,
        "join_matched": matched,
        "join_unmatched": before - matched,
        "join_match_rate": round(100 * matched / before, 2),
        "row_explosion": after - before,
    })

    key_cols = ["lotarea", "bldgarea", "yearbuilt", "numfloors"]
    log["missing_after_join_before_fill"] = {
        c: merged.filter(F.col(c).isNull()).count() for c in key_cols
    }

    for pc, sc in {"lotarea": "land_square_feet",
                   "bldgarea": "gross_square_feet",
                   "yearbuilt": "year_built"}.items():
        before_null = merged.filter(F.col(pc).isNull()).count()
        merged = merged.withColumn(pc, F.coalesce(F.col(pc), F.col(sc)))
        # Referensi memberi label "pluto" untuk setiap nilai akhir yang terisi
        # (termasuk hasil fallback dari Sales); direproduksi agar paritas terjaga.
        merged = merged.withColumn(
            f"{pc}_src",
            F.when(F.col(pc).isNotNull(), "pluto").otherwise("missing"),
        )
        log[f"filled_{pc}_from_sales"] = before_null - merged.filter(F.col(pc).isNull()).count()

    log["missing_final"] = {c: merged.filter(F.col(c).isNull()).count() for c in key_cols}
    log["missing_final_pct"] = {
        c: round(100 * log["missing_final"][c] / after, 2) for c in key_cols
    }

    # Konsistensi lintas sumber pada baris yang cocok.
    m = merged.filter(F.col("pluto_matched") == 1)
    chk = m.select("year_built", "yearbuilt").dropna()
    log["check_year_n"] = chk.count()
    log["check_year_diff"] = chk.filter(F.col("year_built") != F.col("yearbuilt")).count()
    chk2 = m.select("land_square_feet", "lotarea").dropna()
    log["check_land_n"] = chk2.count()
    log["check_land_diff_gt20pct"] = chk2.filter(
        (F.abs(F.col("land_square_feet") - F.col("lotarea")) / F.col("lotarea")) > 0.2
    ).count()

    log["elapsed_sec"] = round(time.time() - t0, 2)
    return merged, log
