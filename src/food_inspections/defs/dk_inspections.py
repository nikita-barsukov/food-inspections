import dagster as dg
import pandas as pd
import requests
from pathlib import Path
from datetime import date
from food_inspections.defs.resources import HetznerStorage
from food_inspections.ingestion import *

SMILEY_DATA_URL = "https://pub.fvst.dk/publikationer/Smileydata.xml"

@dg.asset(group_name="dk_inspections")
def smiley_data_parquet(hetzner: HetznerStorage) -> dg.MaterializeResult:
    path = Path("dk") / f"{date.today():%Y/%m/}" / f"{date.today():%Y_%m_%d}_smiley_data.parquet"
    smiley_data_df = pd.read_xml(SMILEY_DATA_URL)
    with hetzner.open(path) as file:
        smiley_data_df.to_parquet(file, index=False)
    return dg.MaterializeResult(
        metadata={"path": str(path), "row_count": len(smiley_data_df)}
    )

@dg.asset(group_name="dk_inspections")
def smiley_data_xml(hetzner: HetznerStorage) -> dg.MaterializeResult:
    path = snapshot_path("dk", "smiley_data.xml") #f"dk/{date.today():%Y/%m}/{date.today():%Y_%m_%d}_smiley_data.xml"

    return save_raw_file(hetzner, SMILEY_DATA_URL, path)