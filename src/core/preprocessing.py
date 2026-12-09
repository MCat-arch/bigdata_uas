"""Preprocessing Spark: imputasi median, encoding borough, feature vector.

Prinsip (plan bagian 2.5 & 4.3):
  - semua transformasi di-fit HANYA pada training (train-core), lalu dipakai
    untuk validation dan test;
  - family_type tetap numerik ordinal 1/2/3;
  - borough_name -> StringIndexer(handleInvalid="keep") + OneHotEncoder;
  - label sale_price tidak diimputasi.

Dijalankan: python src/core/preprocessing.py
Output:
  - data/interim/prepared/{train_core,validation,test}/
  - models/preprocessing_pipeline/
  - results/reports/preprocessing_report.*
"""
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

# Jalankan sebagai skrip: src/ ada di sys.path agar paket core bisa diimpor.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.ml import Pipeline
from pyspark.ml.feature import Imputer, OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from core import config as cfg
from core.config import ensure_dirs
from core.spark_session import get_spark

VALIDATED = cfg.VALIDATED_DIR / "nyc_housing_validated.parquet"


def load_validated(spark) -> DataFrame:
    return spark.read.parquet(cfg.local_uri(VALIDATED))


def build_pipeline(numeric_features=None) -> Pipeline:
    """Pipeline preprocessing. numeric_features memungkinkan eksperimen tanpa ZIP."""
    numeric_features = list(numeric_features or cfg.NUMERIC_FEATURES)
    imputer = Imputer(
        inputCols=numeric_features,
        outputCols=numeric_features,
        strategy="median",
    )
    indexer = StringIndexer(
        inputCols=cfg.CATEGORICAL_FEATURES,
        outputCols=[f"{c}_index" for c in cfg.CATEGORICAL_FEATURES],
        handleInvalid="keep",
    )
    encoder = OneHotEncoder(
        inputCols=[f"{c}_index" for c in cfg.CATEGORICAL_FEATURES],
        outputCols=[f"{c}_ohe" for c in cfg.CATEGORICAL_FEATURES],
        dropLast=False,
    )
    assembler = VectorAssembler(
        inputCols=numeric_features + [f"{c}_ohe" for c in cfg.CATEGORICAL_FEATURES],
        outputCol="features",
    )
    return Pipeline(stages=[imputer, indexer, encoder, assembler])


def split_train_validation(train: DataFrame, seed: int = cfg.SEED,
                           frac: float = cfg.VALIDATION_FRACTION):
    """Bagi train menjadi train-core dan validation dengan seed tetap."""
    train_core, validation = train.randomSplit([1.0 - frac, frac], seed=seed)
    return train_core, validation


def fit_and_transform(spark, numeric_features=None):
    """Fit pipeline pada train-core dan transform ketiga split."""
    df = load_validated(spark)
    train = df.filter(F.col(cfg.SPLIT_COL) == "train")
    test = df.filter(F.col(cfg.SPLIT_COL) == "test")
    train_core, validation = split_train_validation(train)
    pipeline = build_pipeline(numeric_features)
    model = pipeline.fit(train_core)
    return {
        "model": model,
        "train_core": model.transform(train_core),
        "validation": model.transform(validation),
        "train_full": model.transform(train),
        "test": model.transform(test),
        "counts": {
            "train_full": train.count(),
            "train_core": train_core.count(),
            "validation": validation.count(),
            "test": test.count(),
        },
    }


def main() -> int:
    ensure_dirs()
    spark = get_spark("NYCPropertyPreprocessing")
    df = load_validated(spark)

    train = df.filter(F.col(cfg.SPLIT_COL) == "train")
    test = df.filter(F.col(cfg.SPLIT_COL) == "test")
    train_core, validation = split_train_validation(train)

    pipeline = build_pipeline(cfg.NUMERIC_FEATURES)
    model = pipeline.fit(train_core)

    prepared = {
        "train_core": model.transform(train_core),
        "validation": model.transform(validation),
        "test": model.transform(test),
    }

    counts = {k: v.count() for k, v in prepared.items()}
    null_features = {
        k: v.filter(F.col("features").isNull()).count() for k, v in prepared.items()
    }

    for name, out in prepared.items():
        (out.select(
            "features", F.col(cfg.TARGET), cfg.SPLIT_COL, "borough_name",
            F.col(cfg.ZIP_FEATURE),
        ).repartition(1).write.mode("overwrite").parquet(
            cfg.local_uri(cfg.PREPARED_DIR / name)
        ))

    model.write().overwrite().save(cfg.local_uri(cfg.MODELS_DIR / "preprocessing_pipeline"))

    # bobot imputasi & label encoder
    imputer = model.stages[0]
    indexer_model = model.stages[1]
    assembler = model.stages[3]
    report = {
        "generated_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "counts": counts,
        "null_feature_vectors": null_features,
        "numeric_features": cfg.NUMERIC_FEATURES,
        "categorical_features": cfg.CATEGORICAL_FEATURES,
        "feature_order_note": (
            "Urutan fitur: numeric_features diikuti kolom one-hot borough. "
            "family_type tetap ordinal 1/2/3 tanpa one-hot."
        ),
        "median_imputation_values": {
            k: float(v) for k, v in imputer.surrogateDF.first().asDict().items()
        },
        "borough_labels": indexer_model.labels,
        "assembler_inputs": assembler.getInputCols(),
        "vector_size": prepared["train_core"].select("features").first()[0].size,
        "seed": cfg.SEED,
        "validation_fraction": cfg.VALIDATION_FRACTION,
    }
    (cfg.REPORTS_DIR / "preprocessing_report.json").write_text(
        json.dumps(report, indent=2, default=str), encoding="utf-8"
    )

    md = [
        "# Preprocessing Report",
        "",
        f"Generated (UTC): {report['generated_utc']}",
        "",
        "## Baris per split",
        "",
        "| split | baris | feature vector null |",
        "| --- | --- | --- |",
        *[f"| {k} | {counts[k]:,} | {null_features[k]} |" for k in counts],
        "",
        "## Konfigurasi",
        f"- Numerik: {', '.join(cfg.NUMERIC_FEATURES)}",
        f"- Kategorikal: {', '.join(cfg.CATEGORICAL_FEATURES)} (StringIndexer handleInvalid=keep + OneHotEncoder)",
        "- family_type: ordinal numerik 1/2/3 (1 Family, 2 Family, 3 Family), tanpa one-hot",
        f"- Imputasi median (di-fit pada train-core): {report['median_imputation_values']}",
        f"- Label borough: {report['borough_labels']}",
        f"- Ukuran feature vector: {report['vector_size']}",
        "  (StringIndexer handleInvalid=keep menambah satu bin one-hot untuk nilai tak dikenal; "
        "karena borough_name tidak memiliki missing, bin tersebut selalu nol)",
        f"- Seed: {cfg.SEED}; validasi {int(cfg.VALIDATION_FRACTION * 100)}% dari train",
        "",
        "## Catatan leakage",
        "- Pipeline di-fit hanya pada train-core; validation dan test hanya ditransform.",
        "- Test tidak pernah dipakai untuk fitting imputasi/encoding.",
        "",
    ]
    (cfg.REPORTS_DIR / "preprocessing_report.md").write_text("\n".join(md), encoding="utf-8")
    print("\n".join(md))
    print("vector size:", report["vector_size"])
    print("median imputation:", report["median_imputation_values"])
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
