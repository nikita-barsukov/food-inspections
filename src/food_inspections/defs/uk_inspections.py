import dagster as dg
import pandas as pd
import requests
from pathlib import Path
from datetime import date
from food_inspections.defs.resources import HetznerStorage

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
    path = Path("uk") / f"{date.today():%Y/%m/}" / f"{date.today():%Y_%m_%d}_uk_data.xml"
    path.parent.mkdir(parents=True, exist_ok=True)
    uk_data_response = requests.get(UK_DATA_URL)
    uk_data_response.raise_for_status()

    raw_content = uk_data_response.content
    with hetzner.open(path) as file:
        file.write(raw_content)

    return dg.MaterializeResult(
        metadata={"path": str(path), "lines_count": len(raw_content.splitlines()), "characters_count": len(raw_content)}
    )
