import dagster as dg
import pandas as pd
import requests
from pathlib import Path
from datetime import date
from food_inspections.defs.resources import HetznerStorage
from food_inspections.ingestion import *

UK_DATA_URL = "https://safhrsprodstorage.blob.core.windows.net/opendatafileblobstorage/FHRS_All_en-GB.csv"

@dg.asset(group_name="uk_inspections")
def uk_inspections_parquet(hetzner: HetznerStorage) -> dg.MaterializeResult:
    path = Path("uk") / f"{date.today():%Y/%m/}" / f"{date.today():%Y_%m_%d}_uk_data.parquet"
    uk_data_df = pd.read_csv(UK_DATA_URL)
    with hetzner.open(path) as file:
        uk_data_df.to_parquet(file, index=False)
    return dg.MaterializeResult(
        metadata={"path": str(path), "row_count": len(uk_data_df)}
    )

@dg.asset(group_name="uk_inspections")
def uk_inspections_csv(hetzner: HetznerStorage) -> dg.MaterializeResult:
    path = snapshot_path("uk", "uk_data.csv")  #f"uk/{date.today():%Y/%m}/{date.today():%Y_%m_%d}_uk_data.csv"

    return save_raw_file(hetzner, UK_DATA_URL, path)
