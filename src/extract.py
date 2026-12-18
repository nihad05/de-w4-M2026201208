import json
import random
import shutil
import time
from collections.abc import Iterator
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path

import requests

from src.config import BRONZE_DIR, ExtractConfig
from src.log_setup import get_logger

log = get_logger()

RETRYABLE_STATUS = frozenset({429, 500, 502, 503, 504})
TRANSIENT_ERRORS = (requests.Timeout, requests.ConnectionError)


class RetriesExhausted(RuntimeError):
    pass


def backoff_delay(attempt: int, cfg: ExtractConfig) -> float:
    ceiling = min(cfg.max_delay_s, cfg.base_delay_s * 2 ** (attempt - 1))
    return random.uniform(0, ceiling)


def retry_after_seconds(response: requests.Response) -> float | None:
    value = response.headers.get("Retry-After")
    if value is None:
        return None
    try:
        return max(0.0, float(value))
    except ValueError:
        pass
    try:
        retry_at = parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return None
    return max(0.0, (retry_at - datetime.now(timezone.utc)).total_seconds())


def wait_before_retry(attempt: int, cfg: ExtractConfig, response: requests.Response | None) -> float:
    server_hint = retry_after_seconds(response) if response is not None else None
    if server_hint is not None:
        return server_hint + random.uniform(0, cfg.base_delay_s)
    return backoff_delay(attempt, cfg)


def fetch_page(session: requests.Session, day: str, page: int, cfg: ExtractConfig) -> dict:
    params = {"date": day, "page": page, "per_page": cfg.per_page}
    for attempt in range(1, cfg.max_retries + 2):
        response = None
        try:
            response = session.get(cfg.api_url, params=params, timeout=cfg.timeout_s)
            reason = str(response.status_code)
            log.info("REQUEST date=%s page=%d attempt=%d status=%d", day, page, attempt, response.status_code)
        except TRANSIENT_ERRORS as exc:
            reason = type(exc).__name__
            log.warning("REQUEST date=%s page=%d attempt=%d status=ERR error=%s", day, page, attempt, reason)

        if response is not None and response.status_code == 200:
            return response.json()
        if response is not None and response.status_code not in RETRYABLE_STATUS:
            log.error("FATAL date=%s page=%d status=%d not retryable", day, page, response.status_code)
            response.raise_for_status()
        if attempt > cfg.max_retries:
            log.error("GIVE_UP date=%s page=%d attempts=%d last=%s", day, page, attempt, reason)
            raise RetriesExhausted(f"{day} page {page}: {attempt} attempts, last={reason}")

        wait_s = wait_before_retry(attempt, cfg, response)
        log.info("RETRY date=%s page=%d attempt=%d reason=%s wait_s=%.3f", day, page, attempt, reason, wait_s)
        time.sleep(wait_s)
    raise AssertionError("unreachable")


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
    staging_dir = BRONZE_DIR / f".{day}.staging"
    shutil.rmtree(staging_dir, ignore_errors=True)
    staging_dir.mkdir(parents=True)
    pages = rows = 0
    for page, body in iter_pages(day, cfg):
        write_json_atomic(staging_dir / f"page_{page}.json", body)
        pages += 1
        rows += len(body["items"])
    shutil.rmtree(day_dir, ignore_errors=True)
    staging_dir.rename(day_dir)
    log.info("EXTRACT_DONE date=%s pages=%d rows=%d dir=%s", day, pages, rows, day_dir)
    return day_dir
