import dagster as dg
import pandas as pd
import requests
from pathlib import Path
from datetime import date
from food_inspections.defs.resources import HetznerStorage

SMILEY_DATA_URL = "https://pub.fvst.dk/publikationer/Smileydata.xml"

@dg.asset()
def smiley_data_df() -> pd.DataFrame:
    return pd.read_xml(SMILEY_DATA_URL)

@dg.asset()
def smiley_data_parquet(smiley_data_df: pd.DataFrame, hetzner: HetznerStorage) -> dg.MaterializeResult:
    path = Path("dk") / f"{date.today():%Y/%m/}" / f"{date.today():%Y_%m_%d}_smiley_data.parquet"
    with hetzner.open(path) as file:
        smiley_data_df.to_parquet(file, index=False)
    return dg.MaterializeResult(
        metadata={"path": str(path), "row_count": len(smiley_data_df)}
    )

@dg.asset()
def smiley_data_xml(hetzner: HetznerStorage) -> dg.MaterializeResult:
    path = Path("dk") / f"{date.today():%Y/%m/}" / f"{date.today():%Y_%m_%d}_smiley_data.xml"
    path.parent.mkdir(parents=True, exist_ok=True)
    smiley_response = requests.get(SMILEY_DATA_URL)
    smiley_response.raise_for_status()

    raw_content = smiley_response.content
    with hetzner.open(path) as file:
        file.write(raw_content)

    return dg.MaterializeResult(
        metadata={"path": str(path), "lines_count": len(raw_content.splitlines()), "characters_count": len(raw_content)}
    )

daily_schedule = dg.ScheduleDefinition(
    name="daily_refresh",
    cron_schedule="0 8 * * *",
    target=[smiley_data_df, smiley_data_xml, smiley_data_parquet],
    execution_timezone="Europe/Copenhagen"
)

defs = dg.Definitions(schedules=[daily_schedule])

