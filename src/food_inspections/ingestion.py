import gzip
from contextlib import nullcontext

import dagster as dg
import requests
from datetime import date
from food_inspections.defs.resources import HetznerStorage

def save_raw_file(hetzner: HetznerStorage, url: str, path: str, compress: bool = True) -> dg.MaterializeResult:
    size = 0
    if compress:
        path = f"{path}.gz"
    with requests.get(url, stream=True, timeout=60) as response:
        response.raise_for_status()
        with hetzner.open(path) as file:
            with gzip.open(file, "wb") if compress else nullcontext(file) as target:
                for chunk in response.iter_content(chunk_size=1024 * 1024):
                    target.write(chunk)
                    size += len(chunk)
            stored_size=file.tell()
    return dg.MaterializeResult(metadata={"path": path, "size_bytes": size, "stored_bytes": stored_size})

def snapshot_path(country: str, filename: str,  snapshot_date: date | None = None) -> str:
    snapshot_date = snapshot_date or date.today()
    return f"{country}/{snapshot_date:%Y/%m/%Y_%m_%d}_{filename}"