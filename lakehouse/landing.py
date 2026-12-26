"""Landing helpers: pick the days to fetch, and write a day's reports as one file.

The landing volume is the contract with Auto Loader. A file appears in `incoming/`
whole or not at all: it is written in a scratch folder first, then moved in.
"""
import calendar
import gzip
import json
import os
import re
import tempfile
from collections.abc import Callable, Iterable
from datetime import date, timedelta

from lakehouse.config import Names

_API_FILE = re.compile(r"^(\d{4}-\d{2}-\d{2})\.jsonl\.gz$")
_QUARTER = re.compile(r"^(\d{4})q([1-4])$")


def parse_date_range(start: str, end: str, today: date) -> tuple[date, date] | None:
    """Read the start_date and end_date job parameters; None means "work it out".

    Fails before any API call on input that cannot be right: only one date, a start
    after the end, or an end that is today or later (today's reports are still
    arriving, so a file for today would be incomplete).
    """
    if not start and not end:
        return None
    if not start or not end:
        raise ValueError("pass both start_date and end_date, or neither")
    try:
        first = date.fromisoformat(start)
        last = date.fromisoformat(end)
    except ValueError as error:
        raise ValueError(f"dates must look like 2026-09-26: {error}") from error
    if first > last:
        raise ValueError(f"start_date {start} is after end_date {end}")
    if last >= today:
        raise ValueError(f"end_date {end} must be before today ({today}); today is not complete")
    return first, last


def auto_window(watermark: date | None, today: date) -> tuple[date, date] | None:
    """The days not yet landed: the day after the watermark through yesterday.

    None when that is empty (everything up to yesterday is already landed).
    """
    if watermark is None:
        raise ValueError("nothing landed yet: pass start_date and end_date")
    first = watermark + timedelta(days=1)
    last = today - timedelta(days=1)
    if first > last:
        return None
    return first, last


def days_to_fetch(counts: dict[date, int], max_days: int) -> list[date]:
    """Days that have reports, oldest first, at most max_days of them.

    The cap lets a quarterly refresh catch up over a few runs instead of one huge one.
    """
    with_reports = sorted(day for day, count in counts.items() if count > 0)
    return with_reports[:max_days]


def _quarter_end(quarter: str) -> date:
    """The last day of a quarter folder name: 2026q3 is 2026-09-30."""
    year, number = _QUARTER.match(quarter).groups()
    month = int(number) * 3
    return date(int(year), month, calendar.monthrange(int(year), month)[1])


def landed_watermark(api_dates: list[date], bulk_quarters: list[str]) -> date | None:
    """The last day already fetched, judged only by file and folder names.

    It is the newest API file date or the last day of the newest bulk quarter,
    whichever is later. It never opens a report, so a mistyped receivedate inside
    one cannot move it and make the job skip real days.
    """
    candidates = list(api_dates) + [_quarter_end(quarter) for quarter in bulk_quarters]
    return max(candidates) if candidates else None


def api_file_path(names: Names, day: date) -> str:
    """Where a day's reports land: <incoming>/api/2026-09-26.jsonl.gz."""
    return f"{names.incoming_dir}/api/{day.isoformat()}.jsonl.gz"


def list_landed(names: Names) -> tuple[list[date], list[str]]:
    """API file dates and bulk quarter folders found under the incoming folder.

    Thin file-system code: a Unity Catalog volume is an ordinary folder on serverless.
    A folder or file that does not look like ours is ignored.
    """
    api_dir = os.path.join(names.incoming_dir, "api")
    bulk_dir = os.path.join(names.incoming_dir, "bulk")
    api_dates = []
    if os.path.isdir(api_dir):
        for name in os.listdir(api_dir):
            match = _API_FILE.match(name)
            if match:
                api_dates.append(date.fromisoformat(match.group(1)))
    quarters = []
    if os.path.isdir(bulk_dir):
        # A quarter counts as landed only when a part file is in it: an empty folder
        # (left by a failed first part) must not move the watermark past real days.
        for name in os.listdir(bulk_dir):
            folder = os.path.join(bulk_dir, name)
            if _QUARTER.match(name) and any(
                part.endswith(".jsonl.gz") for part in os.listdir(folder)
            ):
                quarters.append(name)
    return sorted(api_dates), sorted(quarters)


def write_jsonl_gz(
    reports: Iterable[dict],
    final_path: str,
    tmp_dir: str,
    check: Callable[[int], None] | None = None,
) -> int:
    """Write reports as gzip JSON Lines and move the finished file into place.

    The file is built in tmp_dir, which Auto Loader does not watch, so it never sees
    half a file. tmp_dir must be in the same volume as final_path (the move is a rename). `check`, when given, is called with the line count before the move
    and may raise; then nothing reaches final_path. Returns the lines written.
    """
    os.makedirs(tmp_dir, exist_ok=True)
    handle, tmp_path = tempfile.mkstemp(suffix=".jsonl.gz", dir=tmp_dir)
    os.close(handle)
    try:
        count = 0
        with gzip.open(tmp_path, "wt", encoding="utf-8") as out:
            for report in reports:
                out.write(json.dumps(report, separators=(",", ":")) + "\n")
                count += 1
        if check is not None:
            check(count)
        # Only now, with the file complete and checked, is the final folder created.
        os.makedirs(os.path.dirname(final_path), exist_ok=True)
        # os.replace renames inside one file system and fails otherwise. shutil.move
        # would fall back to copying straight into the watched folder, where a broken
        # copy is a partial file that Auto Loader reads and later runs treat as landed.
        os.replace(tmp_path, final_path)
    except BaseException:
        if os.path.exists(tmp_path):
            os.remove(tmp_path)
        raise
    return count
