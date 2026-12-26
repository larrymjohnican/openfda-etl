"""Bulk quarter files: openFDA publishes each quarter as zips of one big JSON document.

Spark cannot read a zip, and one giant JSON document per file suits Spark badly, so
land_bulk streams the reports out of each zip and writes them as JSON Lines instead.
"""
import io
import re
import zipfile
from collections.abc import Iterator

import ijson
import requests

from lakehouse.config import Names
from lakehouse.openfda_api import retry_like_ingest

DOWNLOAD_INDEX_URL = "https://api.fda.gov/download.json"

# "drug-event-0018-of-0036": the number after "drug-event-" is the part number.
_PART_NUMBER = re.compile(r"-(\d{4})-of-\d{4}$")


@retry_like_ingest
def fetch_download_index() -> dict:
    """The list of bulk files openFDA publishes (download.json)."""
    response = requests.get(DOWNLOAD_INDEX_URL, timeout=60)
    response.raise_for_status()
    return response.json()


@retry_like_ingest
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
