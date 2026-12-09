"""Konfigurasi terpusat pipeline Big Data (HDFS + Spark).

Semua path lokal diturunkan dari lokasi file ini. Path HDFS mengikuti
konfigurasi NameNode pada scripts/setup_hdfs.sh.
"""
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]

# ---------------------------------------------------------------- lokal
DATA_DIR = PROJECT_ROOT / "data"
RAW_DIR = DATA_DIR / "raw"
RAW_SALES = RAW_DIR / "property_sales_2025_raw.csv"
RAW_PLUTO = RAW_DIR / "pluto_26v2_raw.csv"

PROCESSED_DIR = DATA_DIR / "processed"
PROCESSED_SALES = PROCESSED_DIR / "sales_clean"
PROCESSED_PLUTO = PROCESSED_DIR / "pluto_clean"
PROCESSED_MERGED = PROCESSED_DIR / "sales_pluto_merged"
PROCESSED_MODEL_READY = PROCESSED_DIR / "model_ready_candidate"

REFERENCE_CLEAN = DATA_DIR / "clean"
REFERENCE_INPUT = DATA_DIR / "input" / "nyc_housing_model_ready.csv"

RESULTS_DIR = PROJECT_ROOT / "results" / "bigdata"
LOGS_DIR = RESULTS_DIR / "logs"
REPORTS_DIR = RESULTS_DIR / "reports"
FIGURES_DIR = RESULTS_DIR / "figures"

DOCS_DIR = PROJECT_ROOT / "docs" / "bigdata"

# ---------------------------------------------------------------- HDFS
HDFS_BASE = "hdfs://localhost:9000/nyc-property"
HDFS_RAW_SALES = f"{HDFS_BASE}/raw/property_sales/sales_2025.csv"
HDFS_RAW_PLUTO = f"{HDFS_BASE}/raw/pluto/pluto_26v2.csv"
HDFS_STAGING = f"{HDFS_BASE}/staging"
HDFS_STAGING_SALES = f"{HDFS_STAGING}/property_sales"
HDFS_STAGING_PLUTO = f"{HDFS_STAGING}/pluto"
HDFS_SALES_CLEAN = f"{HDFS_BASE}/processed/sales_clean"
HDFS_PLUTO_CLEAN = f"{HDFS_BASE}/processed/pluto_clean"
HDFS_MERGED = f"{HDFS_BASE}/processed/sales_pluto_merged"
HDFS_MODEL_READY = f"{HDFS_BASE}/processed/model_ready_candidate"
HDFS_XGBOOST_MODEL_INPUT = f"{HDFS_BASE}/processed/xgboost_model_input"
HDFS_EDA = f"{HDFS_BASE}/analytics/eda"

# ---------------------------------------------------------------- aturan
VALUATION_YEAR = 2025
MIN_PRICE = 10_000
MIN_ZIP_COUNT = 30
SEED = 42
TEST_SIZE = 0.20
N_OOF_FOLDS = 5
EARTH_RADIUS_KM = 6371.0088
MIDTOWN = (40.7580, -73.9855)
WALL_STREET = (40.7074, -74.0113)

BOROUGH_NAMES = {
    1: "Manhattan",
    2: "Bronx",
    3: "Brooklyn",
    4: "Queens",
    5: "Staten Island",
}

PLUTO_WANTED = [
    "BBL", "borough", "address", "postcode", "bldgclass", "landuse",
    "zonedist1", "ownertype", "lotarea", "bldgarea", "resarea", "numbldgs",
    "numfloors", "unitsres", "unitstotal", "lotfront", "lotdepth",
    "bldgfront", "bldgdepth", "assessland", "assesstot", "yearbuilt",
    "yearalter1", "yearalter2", "latitude", "longitude",
]

PLUTO_NUMERIC = [
    "lotarea", "bldgarea", "resarea", "numbldgs", "numfloors", "unitsres",
    "unitstotal", "lotfront", "lotdepth", "bldgfront", "bldgdepth",
    "assessland", "assesstot", "yearbuilt", "yearalter1", "yearalter2",
    "latitude", "longitude",
]

SALES_NUMERIC = [
    "borough", "block", "lot", "residential_units", "commercial_units",
    "total_units", "land_square_feet", "gross_square_feet", "year_built",
    "sale_price", "latitude", "longitude", "community_board",
    "council_district", "bin", "census_tract_2020",
]

SALES_TEXT = [
    "neighborhood", "building_class_category", "building_class_as_of_final",
    "address", "apartment_number", "zip_code", "tax_class_at_time_of_sale",
    "building_class_at_time_of", "nta", "bbl", "ease_ment",
    "tax_class_as_of_final_roll", "sale_date",
]

MERGED_COLUMNS = [
    "borough", "neighborhood", "building_class_category",
    "tax_class_as_of_final_roll", "block", "lot", "ease_ment",
    "building_class_as_of_final", "address", "apartment_number", "zip_code",
    "residential_units", "commercial_units", "total_units",
    "land_square_feet", "gross_square_feet", "year_built",
    "tax_class_at_time_of_sale", "building_class_at_time_of", "sale_price",
    "sale_date", "latitude", "longitude", "community_board",
    "council_district", "bin", "bbl", "census_tract_2020", "nta",
    "family_type", "price_outlier_flag", "borough_code",
    "borough_pluto", "postcode", "address_pluto", "zonedist1", "bldgclass",
    "landuse", "ownertype", "lotarea", "bldgarea", "resarea", "numbldgs",
    "numfloors", "unitsres", "unitstotal", "lotfront", "lotdepth",
    "bldgfront", "bldgdepth", "assessland", "assesstot", "yearbuilt",
    "yearalter1", "yearalter2", "latitude_pluto", "longitude_pluto",
    "pluto_matched", "lotarea_src", "bldgarea_src", "yearbuilt_src",
]

MODEL_READY_COLUMNS = [
    "gross_square_feet", "numfloors", "property_age", "lotarea",
    "zip_price_index_oof", "dist_midtown_km", "dist_wall_street_km",
    "borough_name", "family_type", "sale_price", "data_split",
]


def ensure_dirs() -> None:
    for d in [PROCESSED_DIR, PROCESSED_SALES, PROCESSED_PLUTO, PROCESSED_MERGED,
              PROCESSED_MODEL_READY, RESULTS_DIR, LOGS_DIR, REPORTS_DIR, FIGURES_DIR, DOCS_DIR]:
        d.mkdir(parents=True, exist_ok=True)
