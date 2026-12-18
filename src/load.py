import sqlite3
from datetime import datetime, timezone

import pandas as pd

from src.config import GOLD_DIR, WAREHOUSE_DB
from src.log_setup import get_logger

log = get_logger()

GOLD_TABLE = "gold_sensor_daily"

CREATE_TABLE = f"""
CREATE TABLE IF NOT EXISTS {GOLD_TABLE} (
    sensor TEXT NOT NULL,
    day TEXT NOT NULL,
    city TEXT NOT NULL,
    avg_temp_c REAL NOT NULL,
    max_pm25 REAL NOT NULL,
    hours_pm25_over_35 INTEGER NOT NULL,
    readings INTEGER NOT NULL,
    loaded_at TEXT NOT NULL,
    PRIMARY KEY (sensor, day)
)
"""

UPSERT = f"""
INSERT INTO {GOLD_TABLE}
    (sensor, day, city, avg_temp_c, max_pm25, hours_pm25_over_35, readings, loaded_at)
VALUES
    (:sensor, :day, :city, :avg_temp_c, :max_pm25, :hours_pm25_over_35, :readings, :loaded_at)
ON CONFLICT (sensor, day) DO UPDATE SET
    city = excluded.city,
    avg_temp_c = excluded.avg_temp_c,
    max_pm25 = excluded.max_pm25,
    hours_pm25_over_35 = excluded.hours_pm25_over_35,
    readings = excluded.readings,
    loaded_at = excluded.loaded_at
"""


def connect() -> sqlite3.Connection:
    WAREHOUSE_DB.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(WAREHOUSE_DB)
    conn.execute(CREATE_TABLE)
    return conn


def count_rows(conn: sqlite3.Connection) -> int:
    return conn.execute(f"SELECT COUNT(*) FROM {GOLD_TABLE}").fetchone()[0]


def gold_records(day: str) -> list[dict]:
    gold = pd.read_parquet(GOLD_DIR / f"date={day}" / "sensor_daily.parquet")
    gold["day"] = gold["day"].astype(str)
    gold["loaded_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
    return gold.to_dict(orient="records")


def load_day(day: str) -> int:
    records = gold_records(day)
    with connect() as conn:
        before = count_rows(conn)
        conn.executemany(UPSERT, records)
        after = count_rows(conn)
    log.info("LOAD_DONE date=%s rows=%d count_before=%d count_after=%d", day, len(records), before, after)
    return after
