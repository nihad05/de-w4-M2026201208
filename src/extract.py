import json
from collections.abc import Iterator
from pathlib import Path

import requests

from src.config import BRONZE_DIR, ExtractConfig
from src.log_setup import get_logger

log = get_logger()


def fetch_page(session: requests.Session, day: str, page: int, cfg: ExtractConfig) -> dict:
    params = {"date": day, "page": page, "per_page": cfg.per_page}
    response = session.get(cfg.api_url, params=params, timeout=cfg.timeout_s)
    log.info("REQUEST date=%s page=%d status=%d", day, page, response.status_code)
    response.raise_for_status()
    return response.json()


def iter_pages(day: str, cfg: ExtractConfig) -> Iterator[tuple[int, dict]]:
    with requests.Session() as session:
        page = 1
        while True:
            body = fetch_page(session, day, page, cfg)
            items = body.get("items", [])
            if not items:
                return
            yield page, body
            if len(items) < cfg.per_page:
                return
            page += 1


def write_json_atomic(path: Path, payload: dict) -> None:
    tmp = path.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp.replace(path)


def extract_day(day: str, cfg: ExtractConfig | None = None) -> Path:
    cfg = cfg or ExtractConfig()
    day_dir = BRONZE_DIR / day
    day_dir.mkdir(parents=True, exist_ok=True)
    pages = rows = 0
    for page, body in iter_pages(day, cfg):
        write_json_atomic(day_dir / f"page_{page}.json", body)
        pages += 1
        rows += len(body["items"])
    log.info("EXTRACT_DONE date=%s pages=%d rows=%d dir=%s", day, pages, rows, day_dir)
    return day_dir
