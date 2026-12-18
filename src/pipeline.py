import argparse
import dataclasses
from datetime import date, timedelta

from src.config import API_SEED, STUDENT_ID, ExtractConfig
from src.extract import extract_day
from src.load import load_day
from src.log_setup import get_logger
from src.transform import transform_day


def date_range(start: str, end: str) -> list[str]:
    first, last = date.fromisoformat(start), date.fromisoformat(end)
    return [(first + timedelta(days=offset)).isoformat() for offset in range((last - first).days + 1)]


def run_day(day: str, cfg: ExtractConfig) -> int:
    extract_day(day, cfg)
    transform_day(day)
    return load_day(day)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=f"Week 4 pipeline for student {STUDENT_ID}")
    parser.add_argument("--date", help="single day, YYYY-MM-DD")
    parser.add_argument("--start", help="first day of a range, YYYY-MM-DD")
    parser.add_argument("--end", help="last day of a range, YYYY-MM-DD")
    parser.add_argument("--max-retries", type=int)
    parser.add_argument("--base-delay", type=float)
    parser.add_argument("--max-delay", type=float)
    parser.add_argument("--timeout", type=float)
    args = parser.parse_args()
    if not args.date and not (args.start and args.end):
        parser.error("give --date or both --start and --end")
    return args


def extract_config(args: argparse.Namespace) -> ExtractConfig:
    overrides = {
        "max_retries": args.max_retries,
        "base_delay_s": args.base_delay,
        "max_delay_s": args.max_delay,
        "timeout_s": args.timeout,
    }
    return dataclasses.replace(ExtractConfig(), **{k: v for k, v in overrides.items() if v is not None})


def main() -> None:
    args = parse_args()
    cfg = extract_config(args)
    log = get_logger(console=True)
    days = [args.date] if args.date else date_range(args.start, args.end)
    log.info(
        "RUN_START student=%s api_seed=%d days=%s max_retries=%d base_delay_s=%.2f max_delay_s=%.2f timeout_s=%.1f",
        STUDENT_ID, API_SEED, ",".join(days), cfg.max_retries, cfg.base_delay_s, cfg.max_delay_s, cfg.timeout_s,
    )
    for day in days:
        total = run_day(day, cfg)
        log.info("DAY_DONE date=%s gold_count=%d", day, total)
    log.info("RUN_END days=%d", len(days))


if __name__ == "__main__":
    main()
