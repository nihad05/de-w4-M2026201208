import re
import sqlite3
from collections import Counter

from src.config import LOG_FILE, WAREHOUSE_DB
from src.load import GOLD_TABLE

REQUEST_RE = re.compile(r"REQUEST date=(\S+) page=(\d+) attempt=(\d+) status=(\S+)")
RETRY_RE = re.compile(r"RETRY date=(\S+) page=(\d+) attempt=(\d+) reason=(\S+) wait_s=([\d.]+)")
GIVE_UP_RE = re.compile(r"GIVE_UP date=(\S+) page=(\d+)")

TOP_EXCEEDANCE_SQL = f"""
SELECT sensor, day, hours_pm25_over_35, max_pm25
FROM {GOLD_TABLE}
ORDER BY hours_pm25_over_35 DESC, max_pm25 DESC
LIMIT 5
"""


def log_stats() -> dict:
    statuses: Counter[str] = Counter()
    retry_reasons: Counter[str] = Counter()
    longest_wait = (0.0, "")
    give_ups = 0
    for line in LOG_FILE.read_text(encoding="utf-8").splitlines():
        if match := REQUEST_RE.search(line):
            statuses[match.group(4)] += 1
        elif match := RETRY_RE.search(line):
            retry_reasons[match.group(4)] += 1
            wait = float(match.group(5))
            if wait > longest_wait[0]:
                longest_wait = (wait, line)
        elif GIVE_UP_RE.search(line):
            give_ups += 1
    return {
        "requests": sum(statuses.values()),
        "statuses": statuses,
        "retries": sum(retry_reasons.values()),
        "retry_reasons": retry_reasons,
        "longest_wait": longest_wait,
        "give_ups": give_ups,
    }


def top_exceedances() -> list[tuple]:
    with sqlite3.connect(WAREHOUSE_DB) as conn:
        return conn.execute(TOP_EXCEEDANCE_SQL).fetchall()


def main() -> None:
    stats = log_stats()
    print(f"log file          : {LOG_FILE}")
    print(f"total requests    : {stats['requests']}")
    for status, count in sorted(stats["statuses"].items()):
        print(f"  status {status:<9}: {count}")
    print(f"total retries     : {stats['retries']}  {dict(stats['retry_reasons'])}")
    print(f"gave up           : {stats['give_ups']}")
    wait, line = stats["longest_wait"]
    print(f"longest wait      : {wait:.3f}s")
    print(f"  {line}")
    print("top PM2.5 > 35 (sensor, day, hours, max_pm25):")
    for row in top_exceedances():
        print(f"  {row}")


if __name__ == "__main__":
    main()
