import os
from dataclasses import dataclass
from pathlib import Path

STUDENT_ID = "M2026201208"
API_SEED = 2026201208

ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT / "data"
BRONZE_DIR = DATA_DIR / "bronze"
SILVER_DIR = DATA_DIR / "silver"
GOLD_DIR = DATA_DIR / "gold"
WAREHOUSE_DB = DATA_DIR / "warehouse.db"
LOG_FILE = ROOT / "logs" / "pipeline.log"


@dataclass(frozen=True)
class ExtractConfig:
    api_url: str = os.getenv("W4_API_URL", "http://localhost:8000/v1/readings")
    per_page: int = int(os.getenv("W4_PER_PAGE", "20"))
    timeout_s: float = float(os.getenv("W4_TIMEOUT_S", "5"))
    max_retries: int = int(os.getenv("W4_MAX_RETRIES", "6"))
    base_delay_s: float = float(os.getenv("W4_BASE_DELAY_S", "0.5"))
    max_delay_s: float = float(os.getenv("W4_MAX_DELAY_S", "10"))
