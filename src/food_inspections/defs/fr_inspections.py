import dagster as dg

from food_inspections.defs.resources import HetznerStorage
from food_inspections.ingestion import *

FR_DATA_URL = "https://alimconfiance.agriculture.gouv.fr/api/explore/v2.1/catalog/datasets/export_alimconfiance/exports/parquet/?lang=en&timezone=Europe%2FCopenhagen"

@dg.asset(group_name="fr_inspections")
def fr_data_parquet(hetzner: HetznerStorage) -> dg.MaterializeResult:
    path = snapshot_path("fr", "fr_data.parquet")

    return save_raw_file(hetzner, FR_DATA_URL, path, compress=False)
