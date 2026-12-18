import json
from pathlib import Path

import pandas as pd

from src.config import BRONZE_DIR, GOLD_DIR, SILVER_DIR
from src.log_setup import get_logger

log = get_logger()

PM25_LIMIT = 35.0
SILVER_DTYPES = {
    "sensor": "string",
    "city": "string",
    "temp_c": "float64",
    "pm25": "float64",
}


def read_bronze(day: str) -> pd.DataFrame:
    pages = sorted((BRONZE_DIR / day).glob("page_*.json"))
    if not pages:
        raise FileNotFoundError(f"no bronze pages for {day} in {BRONZE_DIR / day}")
    items = [item for page in pages for item in json.loads(page.read_text(encoding="utf-8"))["items"]]
    return pd.DataFrame(items)


def to_silver(raw: pd.DataFrame, day: str) -> pd.DataFrame:
    silver = raw.astype(SILVER_DTYPES)
    silver["ts"] = pd.to_datetime(raw["ts"], format="%Y-%m-%dT%H:%M:%S")
    silver["day"] = pd.to_datetime(day).date()
    silver = silver.drop_duplicates(subset=["sensor", "ts"], keep="last")
    return silver.sort_values(["sensor", "ts"]).reset_index(drop=True)[
        ["sensor", "city", "ts", "day", "temp_c", "pm25"]
    ]


def to_gold(silver: pd.DataFrame) -> pd.DataFrame:
    gold = (
        silver.assign(over_limit=silver["pm25"] > PM25_LIMIT)
        .groupby(["sensor", "day", "city"], as_index=False)
        .agg(
            avg_temp_c=("temp_c", "mean"),
            max_pm25=("pm25", "max"),
            hours_pm25_over_35=("over_limit", "sum"),
            readings=("ts", "count"),
        )
    )
    gold["avg_temp_c"] = gold["avg_temp_c"].round(2)
    gold["hours_pm25_over_35"] = gold["hours_pm25_over_35"].astype("int64")
    return gold


def write_partition(df: pd.DataFrame, base: Path, day: str, name: str) -> Path:
    partition = base / f"date={day}"
    partition.mkdir(parents=True, exist_ok=True)
    path = partition / name
    df.to_parquet(path, index=False)
    return path


def transform_day(day: str) -> Path:
    silver = to_silver(read_bronze(day), day)
    silver_path = write_partition(silver, SILVER_DIR, day, "readings.parquet")
    gold = to_gold(silver)
    gold_path = write_partition(gold, GOLD_DIR, day, "sensor_daily.parquet")
    log.info(
        "TRANSFORM_DONE date=%s silver_rows=%d gold_rows=%d silver=%s gold=%s",
        day, len(silver), len(gold), silver_path, gold_path,
    )
    return gold_path
