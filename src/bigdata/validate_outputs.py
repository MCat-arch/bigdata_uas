"""Tahap 5: bandingkan output pipeline Big Data dengan dataset referensi.

Referensi: data/clean/*.csv (ETL Notebook 1_3) dan data/input/nyc_housing_model_ready.csv.
Perbandingan numerik memakai toleransi 1e-6; teks dibandingkan persis.
"""
import json
import math
from pathlib import Path

import numpy as np
import pandas as pd

from . import config as cfg

KEY_COLS = ["bbl", "sale_date", "sale_price", "address", "apartment_number"]


def _norm_scalar(v):
    if isinstance(v, (float, np.floating)):
        if math.isnan(v):
            return None
        return round(float(v), 6)
    if isinstance(v, (np.integer,)):
        return int(v)
    if pd.isna(v):
        return None
    return str(v)


def _compare_aligned(ref: pd.DataFrame, ours: pd.DataFrame, key: list[str], name: str) -> dict:
    out = {"dataset": name, "reference_rows": len(ref), "pipeline_rows": len(ours)}
    out["columns_reference"] = list(ref.columns)
    out["columns_pipeline"] = list(ours.columns)
    out["columns_missing_in_pipeline"] = [c for c in ref.columns if c not in ours.columns]
    out["columns_extra_in_pipeline"] = [c for c in ours.columns if c not in ref.columns]

    common = [c for c in ref.columns if c in ours.columns]
    r = ref[common].copy()
    o = ours[common].copy()
    for c in key:
        if c in r.columns:
            r[c] = r[c].astype("string")
            o[c] = o[c].astype("string")
    r = r.sort_values(key, na_position="last").reset_index(drop=True)
    o = o.sort_values(key, na_position="last").reset_index(drop=True)

    out["rows_equal"] = len(r) == len(o)
    n = min(len(r), len(o))
    out["compared_rows"] = n
    per_col = {}
    key_equal = True
    if n:
        for c in key:
            if c in r.columns:
                a, b = r[c].iloc[:n], o[c].iloc[:n]
                eq = (a.fillna("") == b.fillna("")).all()
                key_equal = key_equal and bool(eq)
    out["keys_aligned"] = key_equal

    examples = []
    for c in common:
        a, b = r[c].iloc[:n], o[c].iloc[:n]
        if pd.api.types.is_numeric_dtype(a) and pd.api.types.is_numeric_dtype(b):
            an, bn = a.astype(float), b.astype(float)
            null_mismatch = int((an.isna() != bn.isna()).sum())
            both = an.notna() & bn.notna()
            diff = int(((an[both] - bn[both]).abs() > 1e-6).sum())
            mism = null_mismatch + diff
        else:
            mism = int((a.fillna("").astype(str) != b.fillna("").astype(str)).sum())
        per_col[c] = mism
        if mism and len(examples) < 5:
            idx = np.where((a.fillna("").astype(str) != b.fillna("").astype(str)).to_numpy())[0][:3]
            examples.append({
                "column": c,
                "reference": [_norm_scalar(a.iloc[i]) for i in idx],
                "pipeline": [_norm_scalar(b.iloc[i]) for i in idx],
            })

    out["mismatch_by_column"] = {c: v for c, v in per_col.items() if v}
    out["mismatch_total"] = int(sum(per_col.values()))
    out["examples"] = examples
    out["identical"] = out["mismatch_total"] == 0 and out["rows_equal"] and key_equal
    return out


def run() -> dict:
    res: dict = {"sales_clean": {}, "pluto_clean": {}, "merged": {}, "model_ready": {}}

    ref_sales = pd.read_csv(cfg.REFERENCE_CLEAN / "sales_clean.csv")
    our_sales = pd.read_csv(cfg.PROCESSED_SALES / "sales_clean.csv")
    res["sales_clean"] = _compare_aligned(ref_sales, our_sales, KEY_COLS, "sales_clean")

    ref_pluto = pd.read_csv(cfg.REFERENCE_CLEAN / "pluto_clean.csv")
    our_pluto = pd.read_csv(cfg.PROCESSED_PLUTO / "pluto_clean.csv")
    res["pluto_clean"] = _compare_aligned(ref_pluto, our_pluto, ["bbl"], "pluto_clean")

    ref_merged = pd.read_csv(cfg.REFERENCE_CLEAN / "sales_pluto_merged.csv")
    our_merged = pd.read_csv(cfg.PROCESSED_MERGED / "sales_pluto_merged.csv")
    res["merged"] = _compare_aligned(ref_merged, our_merged, KEY_COLS, "sales_pluto_merged")

    ref_model = pd.read_csv(cfg.REFERENCE_INPUT)
    our_model = pd.read_csv(cfg.PROCESSED_MODEL_READY / "model_ready_candidate.csv")
    sort_cols = [c for c in cfg.MODEL_READY_COLUMNS if c in our_model.columns]
    r = ref_model.reset_index(drop=True)
    o = our_model[sort_cols].reset_index(drop=True)
    per_col, examples = {}, []
    n = min(len(r), len(o))
    for c in sort_cols:
        a, b = r[c].iloc[:n], o[c].iloc[:n]
        if pd.api.types.is_numeric_dtype(a) and pd.api.types.is_numeric_dtype(b):
            an, bn = a.astype(float), b.astype(float)
            mism = int((an.isna() != bn.isna()).sum()) + int(((an - bn).abs() > 1e-6).sum())
        else:
            mism = int((a.fillna("").astype(str) != b.fillna("").astype(str)).sum())
        if mism:
            per_col[c] = mism
            if len(examples) < 5:
                idx = np.where((a.astype(str) != b.astype(str)).to_numpy())[0][:3]
                examples.append({"column": c,
                                 "reference": [_norm_scalar(a.iloc[i]) for i in idx],
                                 "pipeline": [_norm_scalar(b.iloc[i]) for i in idx]})
    res["model_ready"] = {
        "dataset": "model_ready_candidate_vs_input",
        "reference_rows": len(r),
        "pipeline_rows": len(o),
        "rows_equal": len(r) == len(o),
        "columns_reference": list(ref_model.columns),
        "columns_pipeline": sort_cols,
        "mismatch_by_column": per_col,
        "mismatch_total": int(sum(per_col.values())),
        "examples": examples,
        "identical": len(r) == len(o) and sum(per_col.values()) == 0,
        "split_counts": our_model["data_split"].value_counts().to_dict(),
    }

    cfg.REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    (cfg.REPORTS_DIR / "discrepancy_report.json").write_text(json.dumps(res, indent=2), encoding="utf-8")

    lines = ["# Discrepancy Report — Pipeline Big Data vs Referensi", "",
             "Referensi: `data/clean/` (ETL Notebook 1_3) dan `data/input/nyc_housing_model_ready.csv`.",
             "Toleransi numerik 1e-6; teks dibandingkan persis.", ""]
    for name, r in res.items():
        status = "IDENTIK" if r.get("identical") else "BERBEDA"
        lines += [f"## {name}: {status}", "",
                  f"- Baris referensi: {r['reference_rows']:,} | pipeline: {r['pipeline_rows']:,}",
                  f"- Total sel tidak cocok: {r.get('mismatch_total', 0):,}"]
        if r.get("columns_missing_in_pipeline"):
            lines.append(f"- Kolom hilang: {r['columns_missing_in_pipeline']}")
        if r.get("columns_extra_in_pipeline"):
            lines.append(f"- Kolom tambahan: {r['columns_extra_in_pipeline']}")
        if r.get("mismatch_by_column"):
            lines.append("- Kolom berbeda: " + ", ".join(
                f"`{c}` ({v:,})" for c, v in r["mismatch_by_column"].items()))
        if r.get("examples"):
            lines.append("- Contoh: " + json.dumps(r["examples"][:2], ensure_ascii=False))
        lines.append("")
    (cfg.REPORTS_DIR / "discrepancy_report.md").write_text("\n".join(lines), encoding="utf-8")
    return res
