"""Orkestrasi pipeline Big Data tahap 0-3 (ingest -> clean -> join -> fitur)."""
import argparse
import json
import shutil
import time
from pathlib import Path

from . import build_features, clean_pluto, clean_sales, config as cfg, ingest_profile, integrate_sales_pluto
from .spark_session import get_spark, spark_config_report


def write_csv_single(df, target: Path, tmp_name: str) -> None:
    """Tulis satu file CSV dari Spark (coalesce 1) ke path lokal."""
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.parent / tmp_name
    if tmp.exists():
        shutil.rmtree(tmp)
    # fs.defaultFS = HDFS, jadi path lokal harus eksplisit file:///
    (df.coalesce(1).write.mode("overwrite").option("header", True)
     .option("quote", '"').option("escape", '"')
     .csv("file://" + str(tmp)))
    part = next(tmp.glob("part-*.csv"))
    if target.exists():
        target.unlink()
    shutil.move(str(part), str(target))
    shutil.rmtree(tmp)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--skip-profile", action="store_true")
    args = parser.parse_args()

    cfg.ensure_dirs()
    t_start = time.time()
    log = {"started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
    spark = get_spark()
    log["spark"] = spark_config_report(spark)

    try:
        if not args.skip_profile:
            t = time.time()
            log["profiling"] = ingest_profile.run(spark)
            log["profiling"]["wall_sec"] = round(time.time() - t, 2)
        else:
            log["profiling"] = json.loads((cfg.REPORTS_DIR / "profiling.json").read_text())

        sales_raw = ingest_profile.read_sales(spark)
        pluto_raw = ingest_profile.read_pluto(spark)

        t = time.time()
        pluto_clean, pluto_log = clean_pluto.clean(pluto_raw)
        pluto_clean.write.mode("overwrite").parquet(cfg.HDFS_PLUTO_CLEAN)
        write_csv_single(spark.read.parquet(cfg.HDFS_PLUTO_CLEAN),
                         cfg.PROCESSED_PLUTO / "pluto_clean.csv", "_tmp_pluto")
        log["clean_pluto"] = pluto_log
        log["clean_pluto"]["wall_sec"] = round(time.time() - t, 2)

        t = time.time()
        sales_clean, sales_log = clean_sales.clean(sales_raw, pluto_raw)
        sales_clean.write.mode("overwrite").parquet(cfg.HDFS_SALES_CLEAN)
        write_csv_single(spark.read.parquet(cfg.HDFS_SALES_CLEAN).drop("row_order"),
                         cfg.PROCESSED_SALES / "sales_clean.csv", "_tmp_sales")
        log["clean_sales"] = sales_log
        log["clean_sales"]["wall_sec"] = round(time.time() - t, 2)

        t = time.time()
        merged, join_log = integrate_sales_pluto.integrate(sales_clean, pluto_clean)
        merged = merged.select([c for c in cfg.MERGED_COLUMNS if c in merged.columns] +
                               [c for c in merged.columns if c not in cfg.MERGED_COLUMNS])
        merged.write.mode("overwrite").parquet(cfg.HDFS_MERGED)
        write_csv_single(spark.read.parquet(cfg.HDFS_MERGED).drop("row_order"),
                         cfg.PROCESSED_MERGED / "sales_pluto_merged.csv", "_tmp_merged")
        log["join"] = join_log
        log["join"]["wall_sec"] = round(time.time() - t, 2)

        t = time.time()
        merged_pdf = spark.read.parquet(cfg.HDFS_MERGED).toPandas()
        # Parquet tidak menyimpan urutan baris; pulihkan urutan referensi
        # (sort sale_date stabil terhadap urutan mentah) sebelum split/OOF.
        if "row_order" in merged_pdf.columns:
            # Referensi memakai pandas sort_values("sale_date") default
            # (quicksort, tidak stabil) atas urutan mentah. Urutan ini
            # menentukan GroupShuffleSplit/GroupKFold, jadi direproduksi.
            merged_pdf["row_order"] = merged_pdf["row_order"].astype("int64")
            merged_pdf = (merged_pdf.sort_values("row_order")
                          .sort_values("sale_date", kind="quicksort")
                          .drop(columns=["row_order"]).reset_index(drop=True))
        engineered, model_ready, feat_log = build_features.build(merged_pdf)
        model_ready.to_csv(cfg.PROCESSED_MODEL_READY / "model_ready_candidate.csv", index=False)
        spark.createDataFrame(model_ready).write.mode("overwrite").parquet(cfg.HDFS_MODEL_READY)
        log["features"] = feat_log
        log["features"]["wall_sec"] = round(time.time() - t, 2)

        log["status"] = "success"
    except Exception as exc:  # noqa: BLE001
        log["status"] = "failed"
        log["error"] = f"{type(exc).__name__}: {exc}"
        raise
    finally:
        log["total_wall_sec"] = round(time.time() - t_start, 2)
        log["finished_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        (cfg.LOGS_DIR / "pipeline_run.json").write_text(json.dumps(log, indent=2), encoding="utf-8")
        spark.stop()

    print(json.dumps({k: log[k] for k in ("status", "total_wall_sec")}, indent=2))


if __name__ == "__main__":
    main()
