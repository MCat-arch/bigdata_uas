"""Tahap 3C: feature engineering dan dataset siap model.

Split GroupShuffleSplit dan ZIP index OOF dijalankan dengan scikit-learn pada
dataset hasil join (19.429 baris) agar identik dengan protokol ETL referensi.
Spark tetap dipakai untuk seluruh ETL/agregasi; pemilihan ini didokumentasikan
sebagai "diselaraskan deterministik" sesuai catatan plan bagian 8.5.
"""
import json
import time

import numpy as np
import pandas as pd
from sklearn.model_selection import GroupKFold, GroupShuffleSplit

from . import config as cfg


def _zip_price_index(reference: pd.DataFrame, rows: pd.DataFrame) -> pd.Series:
    borough_medians = reference.groupby("borough_name")["sale_price"].median()
    zip_stats = (
        reference.dropna(subset=["borough_name", "zip_norm"])
        .groupby(["borough_name", "zip_norm"])["sale_price"]
        .agg(["median", "size"])
    )
    row_keys = pd.MultiIndex.from_frame(rows[["borough_name", "zip_norm"]])
    zip_medians = zip_stats["median"].reindex(row_keys).to_numpy()
    zip_counts = zip_stats["size"].reindex(row_keys).to_numpy()
    borough_baseline = rows["borough_name"].map(borough_medians).to_numpy(dtype=float)
    borough_baseline = np.where(
        np.isfinite(borough_baseline), borough_baseline, reference["sale_price"].median()
    )
    use_zip = (zip_counts >= cfg.MIN_ZIP_COUNT) & np.isfinite(zip_medians)
    local = np.where(use_zip, zip_medians, borough_baseline)
    return pd.Series(100 * local / borough_baseline, index=rows.index, dtype=float)


def _haversine(lat, lon, ref_lat, ref_lon):
    r = cfg.EARTH_RADIUS_KM
    lat, lon = np.radians(np.asarray(lat, float)), np.radians(np.asarray(lon, float))
    rlat, rlon = np.radians(ref_lat), np.radians(ref_lon)
    a = np.sin((lat - rlat) / 2) ** 2 + np.cos(rlat) * np.cos(lat) * np.sin((lon - rlon) / 2) ** 2
    return 2 * r * np.arcsin(np.sqrt(a))


def build(merged_pdf: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame, dict]:
    t0 = time.time()
    log: dict = {}
    work = merged_pdf.copy().reset_index(drop=True)

    work["sale_price"] = pd.to_numeric(work["sale_price"], errors="coerce")
    work = work.dropna(subset=["sale_price"])
    work = work[work["sale_price"] > 0].copy()

    work["borough_code_num"] = pd.to_numeric(work["borough_code"], errors="coerce")
    work["borough_name"] = work["borough_code_num"].map(cfg.BOROUGH_NAMES)

    work["zip_norm"] = (
        work["zip_code"].astype("string").str.replace(r"\.0$", "", regex=True).str.strip()
        .replace("", pd.NA)
    )

    work["yearbuilt"] = pd.to_numeric(work["yearbuilt"], errors="coerce")
    work.loc[work["yearbuilt"] > 2025, "yearbuilt"] = np.nan
    work["property_age"] = cfg.VALUATION_YEAR - work["yearbuilt"]

    bbl_group = work["bbl"].astype("string")
    missing_bbl = bbl_group.isna()
    if missing_bbl.any():
        bbl_group.loc[missing_bbl] = [f"missing_bbl_row_{i}" for i in work.index[missing_bbl]]

    splitter = GroupShuffleSplit(n_splits=1, test_size=cfg.TEST_SIZE, random_state=cfg.SEED)
    train_pos, test_pos = next(splitter.split(work, groups=bbl_group))

    train_df = work.iloc[train_pos].copy()
    test_df = work.iloc[test_pos].copy()
    train_groups = bbl_group.iloc[train_pos].to_numpy()

    train_df["zip_price_index_oof"] = np.nan
    for fit_pos, score_pos in GroupKFold(n_splits=cfg.N_OOF_FOLDS).split(train_df, groups=train_groups):
        train_df.loc[train_df.index[score_pos], "zip_price_index_oof"] = _zip_price_index(
            train_df.iloc[fit_pos], train_df.iloc[score_pos]
        )
    test_df["zip_price_index_oof"] = _zip_price_index(train_df, test_df)

    train_df["data_split"] = "train"
    test_df["data_split"] = "test"
    engineered = pd.concat([train_df, test_df]).sort_index().copy()

    lat = pd.to_numeric(engineered["latitude"], errors="coerce").fillna(
        pd.to_numeric(engineered["latitude_pluto"], errors="coerce"))
    lon = pd.to_numeric(engineered["longitude"], errors="coerce").fillna(
        pd.to_numeric(engineered["longitude_pluto"], errors="coerce"))
    engineered["dist_midtown_km"] = _haversine(lat, lon, *cfg.MIDTOWN)
    engineered["dist_wall_street_km"] = _haversine(lat, lon, *cfg.WALL_STREET)

    model_ready = engineered[cfg.MODEL_READY_COLUMNS].copy()

    log.update({
        "rows": len(engineered),
        "train_rows": int((engineered["data_split"] == "train").sum()),
        "test_rows": int((engineered["data_split"] == "test").sum()),
        "train_groups": int(engineered.loc[engineered["data_split"] == "train", "bbl"].nunique()),
        "test_groups": int(engineered.loc[engineered["data_split"] == "test", "bbl"].nunique()),
        "group_overlap": int(len(
            set(engineered.loc[engineered["data_split"] == "train", "bbl"]) &
            set(engineered.loc[engineered["data_split"] == "test", "bbl"])
        )),
        "zip_index_null": int(model_ready["zip_price_index_oof"].isna().sum()),
        "zip_index_unique": int(model_ready["zip_price_index_oof"].nunique()),
        "distance_null": int(model_ready["dist_midtown_km"].isna().sum()),
        "elapsed_sec": round(time.time() - t0, 2),
    })
    return engineered, model_ready, log
