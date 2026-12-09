"""Uji robustness hasil enrichment: bootstrap, 5-fold CV, segmen, importance.

Dijalankan setelah run_enrichment_experiment.py.
"""
import json
import sys
from collections import defaultdict
from pathlib import Path

# Jalankan sebagai skrip: src/ ada di sys.path agar paket core bisa diimpor.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import numpy as np
import pandas as pd
from sklearn.model_selection import KFold, train_test_split
from xgboost import XGBRegressor

from core import config as cfg
from core.config import ensure_dirs
from experiments.run_enrichment_experiment import (
    PARAMS,
    SPECS,
    build_matrix,
    load_aligned,
    score,
)

SELECTED = [
    "base",
    "bldg_class+zoning",
    "community_board",
    "location_all",
    "bldg_class+zoning+nta",
    "units_2026_snapshot_leaky",
]
N_BOOT = 2000
BANDS = ["1_<500k", "2_500k-2M", "3_2M-5M", "4_>=5M"]


def fit_one(core, valid, name):
    extra_num, extra_cat = SPECS[name]
    X_core, X_valid, n_features, names = build_matrix(
        core, valid, extra_num, extra_cat
    )
    model = XGBRegressor(
        **PARAMS,
        objective="reg:squarederror",
        tree_method="hist",
        n_jobs=4,
        random_state=42,
    )
    model.fit(X_core, core["sale_price"].to_numpy())
    p = np.clip(model.predict(X_valid), 0, None)
    return p, model, names, n_features


def bootstrap_delta(y, p_base, p_var, rng):
    """CI 95% untuk MAE_base - MAE_var (positif = varian lebih baik)."""
    n = len(y)
    diffs = np.empty(N_BOOT)
    for i in range(N_BOOT):
        idx = rng.integers(0, n, n)
        diffs[i] = np.abs(y[idx] - p_base[idx]).mean() - np.abs(
            y[idx] - p_var[idx]
        ).mean()
    return {
        "mean": float(diffs.mean()),
        "ci_low": float(np.percentile(diffs, 2.5)),
        "ci_high": float(np.percentile(diffs, 97.5)),
        "p_var_better": float((diffs > 0).mean()),
    }


def band_of(y):
    return pd.cut(
        y,
        bins=[-np.inf, 500_000, 2_000_000, 5_000_000, np.inf],
        labels=BANDS,
        right=False,
    ).astype(str)


def band_metrics(y, p, borough):
    frame = pd.DataFrame({"y": y, "p": p, "band": band_of(y), "borough": borough})
    out = {}
    for band in BANDS:
        sub = frame[frame["band"] == band]
        out[band] = {
            "n": int(len(sub)),
            "mae": float(np.abs(sub["y"] - sub["p"]).mean()),
        }
    for b in ["Manhattan", "Brooklyn", "Queens"]:
        sub = frame[frame["borough"] == b]
        out["borough_" + b] = {
            "n": int(len(sub)),
            "mae": float(np.abs(sub["y"] - sub["p"]).mean()),
        }
    return out


def aggregate_importance(names, values):
    agg = defaultdict(float)
    for n, v in zip(names, values):
        for cat in ["borough_name", "building_class_at_time_of", "zonedist1",
                    "nta", "community_board", "council_district"]:
            if n.startswith(cat + "_"):
                agg[cat] += float(v)
                break
        else:
            agg[n] += float(v)
    total = sum(agg.values()) or 1.0
    return {k: round(v / total * 100, 2) for k, v in sorted(
        agg.items(), key=lambda kv: -kv[1]
    )}


def main() -> int:
    ensure_dirs()
    df = load_aligned()
    train = df[df["data_split"] == "train"].reset_index(drop=True)
    core, valid = train_test_split(train, test_size=0.15, random_state=42)
    core, valid = core.reset_index(drop=True), valid.reset_index(drop=True)
    y = valid["sale_price"].to_numpy()
    borough = valid["borough_name"].to_numpy()

    preds, models, names_map, nfeat = {}, {}, {}, {}
    for name in SELECTED:
        print("holdout fit:", name, flush=True)
        preds[name], models[name], names_map[name], nfeat[name] = fit_one(
            core, valid, name
        )

    rng = np.random.default_rng(42)
    boot = {
        name: bootstrap_delta(y, preds["base"], preds[name], rng)
        for name in SELECTED if name != "base"
    }

    bands = {
        name: band_metrics(y, preds[name], borough) for name in SELECTED
    }
    imp = aggregate_importance(names_map["bldg_class+zoning+nta"],
                               models["bldg_class+zoning+nta"].feature_importances_)

    # 5-fold CV pada seluruh train (KFold, seed 42)
    folds = list(KFold(5, shuffle=True, random_state=42).split(train))
    cv_pred = {name: np.zeros(len(train)) for name in SELECTED}
    for fi, (fit_idx, val_idx) in enumerate(folds, 1):
        fit_df = train.iloc[fit_idx].reset_index(drop=True)
        val_df = train.iloc[val_idx].reset_index(drop=True)
        for name in SELECTED:
            print(f"cv fold {fi}: {name}", flush=True)
            p, _, _, _ = fit_one(fit_df, val_df, name)
            cv_pred[name][val_idx] = p
    y_cv = train["sale_price"].to_numpy()
    cv = {name: score(y_cv, cv_pred[name]) for name in SELECTED}
    for name in SELECTED:
        cv[name]["delta_mae"] = cv["base"]["mae"] - cv[name]["mae"]
        cv[name]["delta_pct"] = cv[name]["delta_mae"] / cv["base"]["mae"] * 100

    result = {
        "n_train": int(len(train)),
        "n_core": int(len(core)),
        "n_validation": int(len(valid)),
        "holdout": {
            name: {
                **score(y, preds[name]),
                "delta_mae": score(y, preds["base"])["mae"] - score(y, preds[name])["mae"],
            }
            for name in SELECTED
        },
        "bootstrap": boot,
        "bands": bands,
        "importance_bldg_zoning_nta": imp,
        "cv5": cv,
    }
    (cfg.REPORTS_DIR / "enrichment_deepdive.json").write_text(
        json.dumps(result, indent=2), encoding="utf-8"
    )

    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    names = [n for n in SELECTED if n != "base"]
    vals = [boot[n]["mean"] for n in names]
    lo = [boot[n]["mean"] - boot[n]["ci_low"] for n in names]
    hi = [boot[n]["ci_high"] - boot[n]["mean"] for n in names]
    fig, ax = plt.subplots(figsize=(9, 5.5))
    ax.barh(range(len(names)), vals, xerr=[lo, hi], color="#4472c4",
            error_kw=dict(ecolor="black", capsize=3))
    ax.set_yticks(range(len(names)))
    ax.set_yticklabels(names)
    ax.axvline(0, color="black", lw=1)
    ax.set_xlabel("Δ MAE (USD), positif = varian lebih baik; error bar = CI 95% bootstrap")
    ax.set_title("Enrichment: selisih MAE vs baseline (validation holdout)")
    fig.tight_layout()
    fig.savefig(cfg.FIGURES_DIR / "enrichment_bootstrap.png", dpi=150)
    plt.close(fig)

    base_h = result["holdout"]["base"]
    lines = [
        "# Enrichment — Uji Robustness",
        "",
        f"Train {result['n_train']:,}; holdout {result['n_validation']:,}; "
        "bootstrap 2.000 resample; 5-fold CV pada seluruh train.",
        "",
        "## Holdout dan bootstrap",
        "",
        "| varian | MAE | Δ MAE | CI 95% Δ MAE | P(varian lebih baik) |",
        "| --- | --- | --- | --- | --- |",
    ]
    lines.append(
        f"| base | {base_h['mae']:,.0f} | — | — | — |"
    )
    for n in names:
        h = result["holdout"][n]
        b = boot[n]
        lines.append(
            f"| {n} | {h['mae']:,.0f} | {h['delta_mae']:+,.0f} | "
            f"[{b['ci_low']:+,.0f}; {b['ci_high']:+,.0f}] | {b['p_var_better']:.3f} |"
        )
    lines += [
        "",
        "## 5-fold CV (seluruh train)",
        "",
        "| varian | MAE CV | Δ MAE | Δ % | median AE |",
        "| --- | --- | --- | --- | --- |",
    ]
    for n in SELECTED:
        c = cv[n]
        lines.append(
            f"| {n} | {c['mae']:,.0f} | {c['delta_mae']:+,.0f} | "
            f"{c['delta_pct']:+.2f}% | {c['median_ae']:,.0f} |"
        )
    lines += [
        "",
        "## MAE per segmen (holdout)",
        "",
        "| segmen | base | bldg+zoning+nta | location_all |",
        "| --- | --- | --- | --- |",
    ]
    for band in BANDS + ["borough_Manhattan"]:
        lines.append(
            f"| {band} | {bands['base'][band]['mae']:,.0f} (n={bands['base'][band]['n']}) | "
            f"{bands['bldg_class+zoning+nta'][band]['mae']:,.0f} | "
            f"{bands['location_all'][band]['mae']:,.0f} |"
        )
    lines += [
        "",
        "## Importance varian bldg+zoning+nta (gain, %)",
        "",
        "| fitur | % |",
        "| --- | --- |",
        *[f"| {k} | {v:.2f} |" for k, v in list(imp.items())[:15]],
        "",
        "Grafik: `results/figures/enrichment_bootstrap.png`",
        "",
    ]
    (cfg.REPORTS_DIR / "enrichment_deepdive.md").write_text(
        "\n".join(lines), encoding="utf-8"
    )
    print("\n".join(lines))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
