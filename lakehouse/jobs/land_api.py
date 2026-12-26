"""Job task land_api: write each day of openFDA API reports to the landing volume.

With start_date and end_date, every date in the range is fetched, even one already
landed (that is how a date is re-landed). With both blank, the job works out which
days are missing from the file names in the volume, asks openFDA once which of them
have reports, and fetches the oldest ones, at most max_days_per_run of them.

Entry scripts run as plain files, so the bundle root goes on the path first (see setup.py).
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(sys.argv[0]).resolve().parents[2]))

import logging
from datetime import UTC, date, datetime, timedelta

from lakehouse import landing, openfda_api
from lakehouse.jobs.common import (
    load_api_key,
    names_from_args,
    parse_job_args,
    run_entry,
)
from pipeline import ingest

log = logging.getLogger("land_api")

DEFAULT_MAX_DAYS_PER_RUN = 14


def parse_max_days(text: str) -> int:
    """The max_days_per_run parameter: a positive whole number, blank for the default."""
    if not text:
        return DEFAULT_MAX_DAYS_PER_RUN
    try:
        number = int(text)
    except ValueError:
        number = 0
    if number < 1:
        raise ValueError(f"max_days_per_run must be a whole number of 1 or more, not {text!r}")
    return number


def every_day(first: date, last: date) -> list[date]:
    """All dates from first to last, both included."""
    return [first + timedelta(days=offset) for offset in range((last - first).days + 1)]


def automatic_days(names, today: date, max_days: int) -> list[date]:
    """The days to fetch when no dates were given: those after the watermark with reports."""
    api_dates, quarters = landing.list_landed(names)
    window = landing.auto_window(landing.landed_watermark(api_dates, quarters), today)
    if window is None:
        return []
    counts = openfda_api.fetch_daily_counts(*window)
    return landing.days_to_fetch(counts, max_days)


def main(argv: list[str], dbutils=None, today: date | None = None) -> None:
    """Land the days asked for. `dbutils` and `today` are parameters so tests can set them."""
    args = parse_job_args(argv)
    names = names_from_args(args)
    today = today or datetime.now(UTC).date()

    # Check the parameters first: a bad date must fail before any call to openFDA.
    explicit = landing.parse_date_range(args.start_date, args.end_date, today)
    max_days = parse_max_days(args.max_days_per_run)

    if not load_api_key(dbutils):
        log.warning("secret openfda/api_key not found: running without an API key (slower)")

    days = every_day(*explicit) if explicit else automatic_days(names, today, max_days)
    if not days:
        print("land_api: nothing to land (no days with reports to fetch)")
        return

    tmp_dir = f"{names.landing_dir}/tmp"
    for day in days:
        compact = day.strftime("%Y%m%d")
        reports = ingest.fetch_all_for_window(compact, compact)
        if not reports:
            print(f"land_api: {day} has no reports, no file written")
            continue
        path = landing.api_file_path(names, day)
        written = landing.write_jsonl_gz(reports, path, tmp_dir)
        print(f"land_api: {day} wrote {written} reports to {path}")


if __name__ == "__main__":
    run_entry(main, sys.argv[1:])
