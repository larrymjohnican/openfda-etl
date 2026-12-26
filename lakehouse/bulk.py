"""Bulk quarter files: openFDA publishes each quarter as zips of one big JSON document.

Spark cannot read a zip, and one giant JSON document per file suits Spark badly, so
land_bulk streams the reports out of each zip and writes them as JSON Lines instead.
"""
import io
import logging
import re
import zipfile
from collections.abc import Iterator

import ijson
import requests
from tenacity import (
    RetryCallState,
    before_sleep_log,
    retry,
    retry_if_exception,
    stop_after_attempt,
    wait_exponential,
)

from lakehouse.config import Names
from lakehouse.openfda_api import retry_like_ingest
from pipeline.ingest import is_retryable

log = logging.getLogger(__name__)

DOWNLOAD_INDEX_URL = "https://api.fda.gov/download.json"

# How long to wait after a 429 that says nothing usable, and the longest we will wait
# even when the server asks for more.
RATE_LIMIT_DEFAULT_SECONDS = 60
RETRY_AFTER_CAP_SECONDS = 300

# "drug-event-0018-of-0036": the number after "drug-event-" is the part number.
_PART_NUMBER = re.compile(r"-(\d{4})-of-\d{4}$")


@retry_like_ingest
def fetch_download_index() -> dict:
    """The list of bulk files openFDA publishes (download.json)."""
    response = requests.get(DOWNLOAD_INDEX_URL, timeout=60)
    response.raise_for_status()
    return response.json()


def is_retryable_download(exception: BaseException) -> bool:
    """Retry what pipeline.ingest retries, and also HTTP 429 (too many requests).

    The bulk download host answers 429 when parts are fetched back to back, and
    Among HTTP status errors is_retryable accepts only 5xx, so without this a 429
    would stop the backfill.
    """
    if is_retryable(exception):
        return True
    return (
        isinstance(exception, requests.HTTPError)
        and exception.response is not None
        and exception.response.status_code == 429
    )


def rate_limit_wait(exception: BaseException) -> float | None:
    """Seconds to wait after a 429, or None when the error is not a 429.

    Uses the Retry-After header when it is a whole number of seconds, capped at five
    minutes. A missing header, or the HTTP-date form, counts as not a number: wait a minute.
    """
    if not isinstance(exception, requests.HTTPError) or exception.response is None:
        return None
    if exception.response.status_code != 429:
        return None
    header = exception.response.headers.get("Retry-After", "").strip()
    # Only the ASCII digits 0 to 9: str.isdigit() also accepts characters such as "²"
    # that int() cannot read.
    if not header or not all(character in "0123456789" for character in header):
        return RATE_LIMIT_DEFAULT_SECONDS
    # int() refuses strings of more than 4300 digits, so a number with more digits than
    # the cap (after leading zeros) is over the cap without converting it.
    digits = header.lstrip("0") or "0"
    if len(digits) > len(str(RETRY_AFTER_CAP_SECONDS)):
        return RETRY_AFTER_CAP_SECONDS
    return min(int(digits), RETRY_AFTER_CAP_SECONDS)


_exponential_wait = wait_exponential(multiplier=1, min=2, max=30)


def _wait_before_retry(retry_state: RetryCallState) -> float:
    """After a 429 wait as the server asks; after anything else back off exponentially."""
    seconds = rate_limit_wait(retry_state.outcome.exception())
    if seconds is None:
        return _exponential_wait(retry_state)
    return seconds


@retry(
    stop=stop_after_attempt(4),
    wait=_wait_before_retry,
    retry=retry_if_exception(is_retryable_download),
    before_sleep=before_sleep_log(log, logging.WARNING),
    # After the last attempt, raise the HTTPError itself, not tenacity's RetryError.
    reraise=True,
)
def fetch_zip(url: str) -> bytes:
    """Download one part. The largest is about 180 MB, which fits in memory."""
    response = requests.get(url, timeout=600)
    response.raise_for_status()
    return response.content


def quarter_parts(download_index: dict, quarter: str) -> list[dict]:
    """The parts of one quarter, in part order, as dicts with url, name and records.

    A part belongs to the quarter when its file URL has /drug/event/<quarter>/ in it.
    The name is the file name without .json.zip, for example drug-event-0018-of-0036.
    """
    partitions = download_index["results"]["drug"]["event"]["partitions"]
    parts = []
    for partition in partitions:
        url = partition["file"]
        if f"/drug/event/{quarter}/" not in url:
            continue
        name = url.rsplit("/", 1)[1].removesuffix(".json.zip")
        parts.append({"url": url, "name": name, "records": int(partition["records"])})
    return sorted(parts, key=lambda part: part["name"])


def _part_number(part: dict) -> int:
    return int(_PART_NUMBER.search(part["name"]).group(1))


def select_parts(parts: list[dict], wanted: str) -> list[dict]:
    """The parts the job parameter asks for: blank is all, "18" or "3,18" are numbers.

    A number that is not among the parts raises, so a typo cannot silently land nothing.
    """
    if not wanted.strip():
        return parts
    by_number = {_part_number(part): part for part in parts}
    numbers = set()
    for text in wanted.split(","):
        try:
            number = int(text)
        except ValueError:
            raise ValueError(f"parts must be numbers like 18 or 3,18, not {text.strip()!r}") from None
        if number not in by_number:
            raise ValueError(f"no part {number} in this quarter (it has {sorted(by_number)})")
        numbers.add(number)
    # Always in part order, whatever order the parameter listed them in.
    return [by_number[number] for number in sorted(numbers)]


def iter_reports(zip_bytes: bytes) -> Iterator[dict]:
    """Yield the reports of a part one at a time, without loading the document.

    The zip holds one JSON member shaped {"meta": ..., "results": [...]}; ijson walks
    it and hands out each item of "results" as it is read. use_float turns decimals
    into floats, because the default Decimal cannot be written back with json.dumps.
    """
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as archive:
        members = archive.namelist()
        if len(members) != 1:
            raise ValueError(f"expected one JSON file in the zip, found {len(members)}")
        with archive.open(members[0]) as document:
            yield from ijson.items(document, "results.item", use_float=True)


def bulk_file_path(names: Names, quarter: str, name: str) -> str:
    """Where a part lands: <incoming>/bulk/2026q3/drug-event-0018-of-0036.jsonl.gz."""
    return f"{names.incoming_dir}/bulk/{quarter}/{name}.jsonl.gz"


def verify_count(part: dict, written: int) -> None:
    """Fail when the lines written differ from the records download.json promised."""
    if written != part["records"]:
        raise ValueError(
            f"{part['name']}: wrote {written} reports but download.json says {part['records']}"
        )
