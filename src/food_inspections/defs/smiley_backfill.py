import gzip
import os
from datetime import datetime
from io import BytesIO

import dagster as dg
import pandas as pd

from food_inspections.defs.resources import HetznerStorage
from food_inspections.ingestion import snapshot_path

SOURCE = "container/raw/xml/*/*/*_SmileyData.xml"

def azure_fs():
    from adlfs import AzureBlobFileSystem
    return AzureBlobFileSystem(connection_string=os.environ['AZURE_STORAGE_CONNECTION_STRING'])

@dg.op(out=dg.DynamicOut(str))
def list_legacy_files():
    for source in azure_fs().glob(SOURCE):
        yield dg.DynamicOutput(source, mapping_key=source.split("/")[-1][:10])

@dg.op
def migrate_file(context: dg.OpExecutionContext, source: str, hetzner: HetznerStorage) -> None:
    day = datetime.strptime(source.split("/")[-1][:10], "%Y_%m_%d").date()
    parquet_path = snapshot_path("dk", "smiley_data.parquet", day)

    raw = azure_fs().cat_file(source)
    with hetzner.open(snapshot_path("dk", "smiley_data.xml.gz", day)) as file:
        with gzip.open(file, "wb") as target:
            target.write(raw)
    parquet = pd.read_xml(BytesIO(raw)).to_parquet(index=False)
    with hetzner.open(parquet_path) as file:
        file.write(parquet)

@dg.job(executor_def=dg.multiprocess_executor.configured({"max_concurrent": 4}))
def smiley_backfill():
    list_legacy_files().map(migrate_file)