import dagster as dg
import requests
from datetime import date
from food_inspections.defs.resources import HetznerStorage

def save_raw_file(hetzner: HetznerStorage, url: str, path: str) -> dg.MaterializeResult:
    size = 0
    with requests.get(url, stream=True, timeout=60) as response:
        response.raise_for_status()
        with hetzner.open(path) as file:
            for chunk in response.iter_content(chunk_size=1024 * 1024):
                file.write(chunk)
                size += len(chunk)
    return dg.MaterializeResult(metadata={"path": path, "size_bytes": size})

def snapshot_path(country: str, filename: str,  snapshot_date: date | None = None) -> str:
    snapshot_date = snapshot_date or date.today()
    return f"{country}/{snapshot_date:%Y/%m/%Y_%m_%d}_{filename}"