"""Lanjutkan pipeline dari tahap integrasi memakai Parquet HDFS yang sudah ada."""
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from bigdata import build_features, config as cfg, integrate_sales_pluto  # noqa: E402
from bigdata.run_pipeline import write_csv_single  # noqa: E402
from bigdata.spark_session import get_spark  # noqa: E402

t_start = time.time()
spark = get_spark("NYCPropertyBigDataJoin")
log_path = cfg.LOGS_DIR / "pipeline_run.json"
log = json.loads(log_path.read_text()) if log_path.exists() else {}
log["resumed_from_join"] = True

try:
    sales_clean = spark.read.parquet(cfg.HDFS_SALES_CLEAN)
    pluto_clean = spark.read.parquet(cfg.HDFS_PLUTO_CLEAN)
    print("sales:", sales_clean.count(), "pluto:", pluto_clean.count())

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
    if "row_order" in merged_pdf.columns:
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
finally:
    log["total_wall_sec"] = round(time.time() - t_start, 2)
    log["finished_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    log_path.write_text(json.dumps(log, indent=2), encoding="utf-8")
    spark.stop()

print(json.dumps({"status": log.get("status"), "join": log.get("join"), "features": log.get("features")}, indent=2))
