"""Konfigurasi terpusat proyek NYC Property XGBoost.

Semua path diturunkan dari lokasi file ini sehingga skrip dapat dijalankan
dari mana pun. Tidak ada path absolut yang di-hardcode.
"""
from pathlib import Path
from urllib.parse import unquote

# ---------------------------------------------------------------- paths
PROJECT_ROOT = Path(__file__).resolve().parents[2]

DATA_DIR = PROJECT_ROOT / "data"
INPUT_CSV = DATA_DIR / "input" / "nyc_housing_model_ready.csv"
REFERENCE_DIR = DATA_DIR / "clean"
PROCESSED_DIR = DATA_DIR / "processed"
PROCESSED_MERGED = PROCESSED_DIR / "sales_pluto_merged"
INTERIM_DIR = DATA_DIR / "interim"
VALIDATED_DIR = INTERIM_DIR / "validated"
PREPARED_DIR = INTERIM_DIR / "prepared"
OUTPUT_DIR = DATA_DIR / "output"
PREDICTIONS_DIR = OUTPUT_DIR / "predictions"
METRICS_DIR = OUTPUT_DIR / "metrics"
EXPERIMENT_DIR = OUTPUT_DIR / "experiment_results"

MODELS_DIR = PROJECT_ROOT / "models"
FINAL_MODEL_DIR = MODELS_DIR / "final_xgboost_spark"
TWO_STAGE_MODEL_DIR = MODELS_DIR / "two_stage"
EXPERIMENT_MODEL_DIR = MODELS_DIR / "experiment_models"

RESULTS_DIR = PROJECT_ROOT / "results"
FIGURES_DIR = RESULTS_DIR / "figures"
LOGS_DIR = RESULTS_DIR / "logs"
REPORTS_DIR = RESULTS_DIR / "reports"

NOTEBOOKS_DIR = PROJECT_ROOT / "notebooks"
DOCS_DIR = PROJECT_ROOT / "docs"
SCREENSHOTS_DIR = PROJECT_ROOT / "screenshots"

# ---------------------------------------------------------------- data
TARGET = "sale_price"
SPLIT_COL = "data_split"

NUMERIC_FEATURES = [
    "gross_square_feet",
    "numfloors",
    "property_age",
    "lotarea",
    "zip_price_index_oof",
    "dist_midtown_km",
    "dist_wall_street_km",
    "family_type",
]
ZIP_FEATURE = "zip_price_index_oof"
NUMERIC_FEATURES_NO_ZIP = [c for c in NUMERIC_FEATURES if c != ZIP_FEATURE]
CATEGORICAL_FEATURES = ["borough_name"]

EXPECTED_COLUMNS = [
    "gross_square_feet",
    "numfloors",
    "property_age",
    "lotarea",
    "zip_price_index_oof",
    "dist_midtown_km",
    "dist_wall_street_km",
    "borough_name",
    "family_type",
    "sale_price",
    "data_split",
]

# family_type -> jumlah keluarga (ordinal eksplisit, definisi feature dictionary)
FAMILY_TYPE_MAP = {
    "1 Family": 1,
    "2 Family": 2,
    "3 Family": 3,
}

# ---------------------------------------------------------------- experiment
SEED = 42
VALIDATION_FRACTION = 0.15  # train-core : validation = 85 : 15
SCREENING_CANDIDATES = {
    "A_wuxi_inspired": {
        "n_estimators": 200,
        "max_depth": 6,
        "learning_rate": 0.10,
        "min_child_weight": 4,
        "subsample": 0.80,
        "colsample_bytree": 0.80,
        "gamma": 0.10,
        "reg_alpha": 0.0,
        "reg_lambda": 1.0,
    },
    "B_moderate": {
        "n_estimators": 500,
        "max_depth": 4,
        "learning_rate": 0.05,
        "min_child_weight": 5,
        "subsample": 0.80,
        "colsample_bytree": 0.80,
        "gamma": 0.10,
        "reg_alpha": 0.0,
        "reg_lambda": 1.5,
    },
    "C_lisbon_inspired": {
        "n_estimators": 1000,
        "max_depth": 8,
        "learning_rate": 0.02,
        "min_child_weight": 8,
        "subsample": 0.72,
        "colsample_bytree": 0.60,
        "gamma": 0.20,
        "reg_alpha": 1.0,
        "reg_lambda": 2.0,
    },
}
OBJECTIVE = "reg:squarederror"

# Ruang pencarian random search (plan bagian 5.5)
SEARCH_SPACE = {
    "n_estimators": (200, 1200),          # int
    "max_depth": (3, 9),                  # int
    "learning_rate": (0.01, 0.15),        # log-uniform
    "min_child_weight": (1, 12),          # int
    "subsample": (0.65, 1.0),             # uniform
    "colsample_bytree": (0.5, 1.0),       # uniform
    "gamma": (0.0, 0.5),                  # uniform
    "reg_alpha": (0.0, 3.0),              # uniform
    "reg_lambda": (0.5, 5.0),             # uniform
}
N_RANDOM_TRIALS = 15

SIZE_FRACTIONS = [0.25, 0.50, 0.75, 1.00]
SIZE_REPEATS = 3

# ---------------------------------------------------------------- spark
SPARK_MASTER = "local[*]"
SPARK_APP_NAME = "NYCPropertyXGBoost"
SPARK_DRIVER_MEMORY = "5g"
SPARK_SHUFFLE_PARTITIONS = 8
SPARK_SEED = SEED


def local_uri(path: str | Path) -> str:
    """Return an explicit file URI for Spark local-filesystem paths.

    `as_uri()` memakai percent-encoding (spasi menjadi `%20`), sedangkan
    Hadoop/Spark tidak selalu men-decode-nya. URI dikembalikan dalam bentuk
    yang sudah di-unquote agar path dengan spasi tetap terbaca.
    """
    return unquote(Path(path).resolve().as_uri())


def ensure_dirs() -> None:
    """Buat seluruh direktori output yang dibutuhkan."""
    for d in [
        INTERIM_DIR,
        VALIDATED_DIR,
        PREPARED_DIR,
        OUTPUT_DIR,
        PREDICTIONS_DIR,
        METRICS_DIR,
        EXPERIMENT_DIR,
        MODELS_DIR,
        FINAL_MODEL_DIR,
        EXPERIMENT_MODEL_DIR,
        FIGURES_DIR,
        LOGS_DIR,
        REPORTS_DIR,
    ]:
        d.mkdir(parents=True, exist_ok=True)
