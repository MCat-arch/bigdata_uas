"""Tahap 4: EDA dari curated dataset hasil ETL (Parquet HDFS).

Agregasi memakai Spark DataFrame; hanya kolom yang dibutuhkan untuk Spearman,
VIF, eta-squared, dan visualisasi yang dikumpulkan ke Pandas (19.429 baris).
"""
import json
import time

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from pyspark.sql import functions as F

from . import config as cfg

NUMERIC_EDA = ["sale_price", "gross_square_feet", "lotarea", "yearbuilt",
               "numfloors", "unitsres", "unitstotal", "assesstot", "assessland"]
CATEGORICAL_EDA = ["borough_code", "family_type", "bldgclass", "zonedist1", "nta"]

PRICE_BINS = [0, 500_000, 1_000_000, 2_000_000, 3_000_000,
              5_000_000, 7_500_000, 10_000_000, float("inf")]
PRICE_LABELS = ["<500k", "500k-1jt", "1-2jt", "2-3jt", "3-5jt", "5-7.5jt", "7.5-10jt", ">=10jt"]


def _pct_table(df: pd.DataFrame, by: str) -> pd.DataFrame:
    g = df.groupby(by)["sale_price"]
    out = pd.DataFrame({
        "n": g.count(), "median": g.median(), "mean": g.mean(),
        "q1": g.quantile(0.25), "q3": g.quantile(0.75),
    }).sort_values("median", ascending=False)
    out["share_pct"] = (100 * out["n"] / out["n"].sum()).round(2)
    return out.round(2)


def _eta_squared(df: pd.DataFrame, col: str, min_count: int = 30) -> float:
    vc = df[col].value_counts()
    keep = vc[vc >= min_count].index
    x = df[col].where(df[col].isin(keep), "Kategori jarang").astype(str)
    y = np.log10(df["sale_price"].astype(float))
    grand = y.mean()
    ss_total = ((y - grand) ** 2).sum()
    ss_between = sum(len(g) * (g["y"].mean() - grand) ** 2
                     for _, g in pd.DataFrame({"x": x, "y": y}).groupby("x"))
    return float(ss_between / ss_total)


def _vif(df: pd.DataFrame) -> pd.DataFrame:
    cols = ["lotarea", "gross_square_feet", "yearbuilt", "numfloors", "unitsres", "unitstotal"]
    d = df[cols].apply(pd.to_numeric, errors="coerce").dropna()
    corr = np.corrcoef(d.to_numpy(), rowvar=False)
    inv = np.linalg.pinv(corr)
    return pd.DataFrame({
        "feature": cols,
        "vif": [round(float(inv[i, i]), 3) for i in range(len(cols))],
        "n_complete": len(d),
    })


def run(spark) -> dict:
    t0 = time.time()
    cfg.ensure_dirs()
    df = spark.read.parquet(cfg.HDFS_MERGED)
    rows = df.count()

    # --- statistik deskriptif via Spark
    aggs = []
    for c in NUMERIC_EDA:
        aggs += [
            F.count(c).alias(f"{c}__n"),
            F.avg(c).alias(f"{c}__mean"),
            F.stddev(c).alias(f"{c}__std"),
            F.min(c).alias(f"{c}__min"),
            F.max(c).alias(f"{c}__max"),
            F.percentile(c, 0.25).alias(f"{c}__q1"),
            F.percentile(c, 0.50).alias(f"{c}__q2"),
            F.percentile(c, 0.75).alias(f"{c}__q3"),
        ]
    row = df.agg(*aggs).first().asDict()
    desc = pd.DataFrame({
        c: {k: row[f"{c}__{k}"] for k in ("n", "mean", "std", "min", "q1", "q2", "q3", "max")}
        for c in NUMERIC_EDA
    }).T.round(2).rename(columns={"q1": "q1", "q2": "median", "q3": "q3"})

    # --- missing
    miss = df.select([
        (100 * F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)) / rows).alias(c)
        for c in df.columns
    ]).first().asDict()
    miss_s = pd.Series(miss).sort_values(ascending=False)

    # --- distribusi harga
    binned = df.withColumn(
        "price_band", F.when(F.col("sale_price") < 500_000, PRICE_LABELS[0])
        .when(F.col("sale_price") < 1_000_000, PRICE_LABELS[1])
        .when(F.col("sale_price") < 2_000_000, PRICE_LABELS[2])
        .when(F.col("sale_price") < 3_000_000, PRICE_LABELS[3])
        .when(F.col("sale_price") < 5_000_000, PRICE_LABELS[4])
        .when(F.col("sale_price") < 7_500_000, PRICE_LABELS[5])
        .when(F.col("sale_price") < 10_000_000, PRICE_LABELS[6])
        .otherwise(PRICE_LABELS[7]))
    dist = binned.groupBy("price_band").count().toPandas()
    dist["price_band"] = pd.Categorical(dist["price_band"], PRICE_LABELS, ordered=True)
    dist = dist.sort_values("price_band").reset_index(drop=True)

    # --- subset untuk analisis lanjutan
    cols = list(dict.fromkeys(NUMERIC_EDA + CATEGORICAL_EDA + ["price_outlier_flag"]))
    pdf = df.select(cols).toPandas()
    pdf["property_age"] = cfg.VALUATION_YEAR - pd.to_numeric(pdf["yearbuilt"], errors="coerce")
    pdf.loc[pdf["property_age"] < 0, "property_age"] = np.nan

    borough_names = {1: "Manhattan", 2: "Bronx", 3: "Brooklyn", 4: "Queens", 5: "Staten Island"}
    # borough_code tersimpan sebagai integer pada sales_clean
    pdf["borough_name"] = pd.to_numeric(pdf["borough_code"], errors="coerce").map(borough_names)

    by_boro = _pct_table(pdf, "borough_name")
    by_family = _pct_table(pdf, "family_type")

    # --- Spearman & eta2
    spearman = {}
    for c in [x for x in NUMERIC_EDA if x != "sale_price"]:
        d = pdf[[c, "sale_price"]].apply(pd.to_numeric, errors="coerce").dropna()
        if len(d) > 10:
            spearman[c] = round(float(d[c].rank().corr(d["sale_price"].rank())), 4)
    eta2 = {c: round(_eta_squared(pdf, c), 4) for c in CATEGORICAL_EDA}
    vif = _vif(pdf)

    # --- outlier
    lp = np.log10(pdf["sale_price"].astype(float).dropna())
    q1, q3 = lp.quantile([0.25, 0.75])
    iqr = q3 - q1
    lin = pdf["sale_price"].dropna()
    lq1, lq3 = lin.quantile([0.25, 0.75])
    liqr = lq3 - lq1
    outlier = {
        "log_iqr_range": [round(10 ** (q1 - 1.5 * iqr)), round(10 ** (q3 + 1.5 * iqr))],
        "log_iqr_flagged": int(((lp < q1 - 1.5 * iqr) | (lp > q3 + 1.5 * iqr)).sum()),
        "linear_iqr_range": [round(lq1 - 1.5 * liqr), round(lq3 + 1.5 * liqr)],
        "linear_iqr_flagged": int(((lin < lq1 - 1.5 * liqr) | (lin > lq3 + 1.5 * liqr)).sum()),
        "price_outlier_flag_sum": int(pdf["price_outlier_flag"].sum()),
        "skewness": round(float(pdf["sale_price"].skew()), 3),
    }

    age = pdf["property_age"]
    age_stats = {
        "count": int(age.count()),
        "median": round(float(age.median()), 1),
        "mean": round(float(age.mean()), 1),
        "ge_100": int((age >= 100).sum()),
        "ge_100_pct": round(100 * (age >= 100).mean(), 2),
    }

    # --- figures
    fig_dir = cfg.FIGURES_DIR
    fig_dir.mkdir(parents=True, exist_ok=True)
    plt.rcParams.update({"figure.dpi": 110, "font.size": 9})

    fig, ax = plt.subplots(1, 2, figsize=(12, 4.2))
    ax[0].bar(dist["price_band"].astype(str), dist["count"], color="#4472c4")
    ax[0].set_title("Jumlah transaksi per rentang harga")
    ax[0].tick_params(axis="x", rotation=35)
    cap = pdf.loc[pdf["sale_price"] <= pdf["sale_price"].quantile(0.95), "sale_price"] / 1e6
    ax[1].boxplot(cap, vert=True, showfliers=False)
    ax[1].set_title("Sebaran harga (s.d. P95, outlier tidak dihapus)")
    ax[1].set_ylabel("USD juta")
    fig.tight_layout()
    fig.savefig(fig_dir / "sale_price_distribution.png")
    plt.close(fig)

    fig, ax = plt.subplots(1, 2, figsize=(12, 4.2))
    ax[0].bar(by_boro.index, by_boro["median"], color="#70ad47")
    ax[0].set_title("Median harga per borough")
    ax[0].set_ylabel("USD")
    ax[0].tick_params(axis="x", rotation=20)
    data = [pdf.loc[pdf["borough_name"] == b, "sale_price"].dropna() for b in by_boro.index]
    ax[1].boxplot(data, tick_labels=list(by_boro.index), showfliers=False)
    ax[1].set_title("Sebaran harga per borough (tanpa outlier tampil)")
    ax[1].tick_params(axis="x", rotation=20)
    fig.tight_layout()
    fig.savefig(fig_dir / "sale_price_by_borough.png")
    plt.close(fig)

    fig, ax = plt.subplots(1, 2, figsize=(12, 4.2))
    ax[0].bar(by_family.index, by_family["median"], color="#ed7d31")
    ax[0].set_title("Median harga per family type")
    ax[0].set_ylabel("USD")
    data = [pdf.loc[pdf["family_type"] == f, "sale_price"].dropna() for f in by_family.index]
    ax[1].boxplot(data, tick_labels=list(by_family.index), showfliers=False)
    ax[1].set_title("Sebaran harga per family type (tanpa outlier tampil)")
    fig.tight_layout()
    fig.savefig(fig_dir / "sale_price_by_family_type.png")
    plt.close(fig)

    corr_cols = [c for c in NUMERIC_EDA if pdf[c].notna().sum() > 100]
    corr = pdf[corr_cols].apply(pd.to_numeric, errors="coerce").corr(method="spearman")
    fig, ax = plt.subplots(figsize=(7.5, 6))
    im = ax.imshow(corr, cmap="RdBu_r", vmin=-1, vmax=1)
    ax.set_xticks(range(len(corr_cols)), corr_cols, rotation=45, ha="right")
    ax.set_yticks(range(len(corr_cols)), corr_cols)
    for i in range(len(corr_cols)):
        for j in range(len(corr_cols)):
            ax.text(j, i, f"{corr.iloc[i, j]:.2f}", ha="center", va="center", fontsize=7)
    fig.colorbar(im, ax=ax, shrink=0.8)
    ax.set_title("Korelasi Spearman antarfitur numerik")
    fig.tight_layout()
    fig.savefig(fig_dir / "feature_correlation.png")
    plt.close(fig)

    fig, ax = plt.subplots(figsize=(10, 4))
    vals = np.log10(pdf["sale_price"].astype(float).dropna())
    ax.hist(vals, bins=60, color="#a5a5a5")
    for v in (q1 - 1.5 * iqr, q3 + 1.5 * iqr):
        ax.axvline(v, color="red", linestyle="--", label=f"batas log-IQR ({10**v:,.0f} USD)")
    ax.set_title("Distribusi log10(harga) dan batas outlier log-IQR")
    ax.set_xlabel("log10(sale_price)")
    ax.legend()
    fig.tight_layout()
    fig.savefig(fig_dir / "sale_price_outliers.png")
    plt.close(fig)

    fig, ax = plt.subplots(2, 2, figsize=(12, 9))
    ax[0, 0].scatter(pdf["lotarea"], pdf["sale_price"], s=4, alpha=0.3)
    ax[0, 0].set_xscale("log"); ax[0, 0].set_yscale("log")
    ax[0, 0].set_title("lotarea vs sale_price (log-log)")
    ax[0, 1].scatter(pdf["gross_square_feet"], pdf["sale_price"], s=4, alpha=0.3)
    ax[0, 1].set_xscale("log"); ax[0, 1].set_yscale("log")
    ax[0, 1].set_title("gross_square_feet vs sale_price (log-log)")
    yb = pd.to_numeric(pdf["yearbuilt"], errors="coerce")
    m = yb.between(1700, 2025)
    ax[1, 0].scatter(yb[m], pdf.loc[m, "sale_price"], s=4, alpha=0.3)
    ax[1, 0].set_yscale("log")
    ax[1, 0].set_title("yearbuilt vs sale_price (semilog-Y)")
    ax[1, 1].scatter(pdf["numfloors"], pdf["sale_price"], s=4, alpha=0.3)
    ax[1, 1].set_yscale("log")
    ax[1, 1].set_xlim(1, 15)
    ax[1, 1].set_title("numfloors vs sale_price (semilog-Y)")
    fig.tight_layout()
    fig.savefig(fig_dir / "feature_relationships.png")
    plt.close(fig)

    exec_log = {
        "rows": rows,
        "columns": len(df.columns),
        "numeric_columns_eda": NUMERIC_EDA,
        "categorical_columns_eda": CATEGORICAL_EDA,
        "elapsed_sec": round(time.time() - t0, 2),
    }
    (cfg.LOGS_DIR / "eda_execution.json").write_text(json.dumps(exec_log, indent=2), encoding="utf-8")

    report = {
        "rows": rows,
        "descriptive": desc.to_dict(orient="index"),
        "missing_pct": miss_s.round(2).to_dict(),
        "price_distribution": dist.set_index("price_band")["count"].to_dict(),
        "by_borough": by_boro.to_dict(orient="index"),
        "by_family_type": by_family.to_dict(orient="index"),
        "spearman": spearman,
        "eta_squared": eta2,
        "vif": vif.to_dict(orient="records"),
        "outliers": outlier,
        "property_age": age_stats,
        "elapsed_sec": exec_log["elapsed_sec"],
    }
    (cfg.REPORTS_DIR / "eda_metrics.json").write_text(json.dumps(report, indent=2), encoding="utf-8")

    md = [
        "# EDA — Dataset Hasil ETL Big Data", "",
        f"Sumber: `{cfg.HDFS_MERGED}` (Parquet HDFS), **{rows:,} baris**, {len(df.columns)} kolom.",
        "Agregasi Spark; Spearman/VIF/eta-squared dihitung dari subset kolom yang dikumpulkan ke Pandas (19.429 baris).", "",
        "## 1. Statistik deskriptif", "",
        desc.to_markdown(), "",
        "## 2. Missing values (teratas, %)", "",
        miss_s.head(12).round(2).to_frame("missing_pct").to_markdown(), "",
        "## 3. Distribusi harga", "",
        f"- Skewness: **{outlier['skewness']}**.",
        f"- Rentang log-IQR: {outlier['log_iqr_range'][0]:,} – {outlier['log_iqr_range'][1]:,} USD; "
        f"{outlier['log_iqr_flagged']:,} transaksi ditandai.",
        f"- IQR linear (pembanding): {outlier['linear_iqr_range'][0]:,} – {outlier['linear_iqr_range'][1]:,} USD; "
        f"{outlier['linear_iqr_flagged']:,} ditandai.",
        "", dist.to_markdown(index=False), "",
        "## 4. Harga per borough", "", by_boro.to_markdown(), "",
        "## 5. Harga per family type", "", by_family.to_markdown(), "",
        "## 6. Screening fitur", "",
        "Spearman terhadap `sale_price`:", "",
        pd.Series(spearman).sort_values(ascending=False).to_frame("spearman").to_markdown(), "",
        "Eta-squared terhadap log10(harga), kategori <30 transaksi digabung:", "",
        pd.Series(eta2).sort_values(ascending=False).to_frame("eta_squared").to_markdown(), "",
        "## 7. Multikolinearitas (VIF)", "", vif.to_markdown(index=False), "",
        "## 8. Outlier", "",
        f"- `price_outlier_flag` menyala pada {outlier['price_outlier_flag_sum']:,} baris "
        "(metode log10-IQR, tidak dihapus).", "",
        "## 9. Hubungan fisik dan umur", "",
        f"- `property_age`: median {age_stats['median']} tahun, rata-rata {age_stats['mean']} tahun.",
        f"- Bangunan berusia >=100 tahun: {age_stats['ge_100']:,} ({age_stats['ge_100_pct']}%).",
        f"- Scatter tercakup pada `figures/feature_relationships.png`.", "",
        "## 10. Catatan metode", "",
        "- Tanpa hubungan sebab-akibat; seluruh angka deskriptif.",
        "- Harga ekstrem tidak dihapus; hanya ditandai.",
        "- `assesstot`/`assessland`/`unitsres`/`unitstotal` dibahas untuk EDA, tidak dipakai sebagai fitur model (snapshot 2026).",
        f"- Waktu eksekusi EDA: {exec_log['elapsed_sec']} detik.",
    ]
    (cfg.REPORTS_DIR / "eda_report.md").write_text("\n".join(md), encoding="utf-8")
    return report
