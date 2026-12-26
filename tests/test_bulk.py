"""Bulk quarter files: choosing parts, streaming reports out of a zip, checking counts."""
import io
import json
import zipfile
from decimal import Decimal

import pytest
import requests

from lakehouse import bulk
from lakehouse.config import Names

BASE = "https://download.open.fda.gov/drug/event"


def part_entry(quarter, number, records=12000):
    return {
        "display_name": f"{quarter} (part {number} of 36)",
        "file": f"{BASE}/{quarter}/drug-event-{number:04d}-of-0036.json.zip",
        "size_mb": "4.09",
        "records": records,
    }


def download_index():
    """The part of download.json that matters: results.drug.event.partitions."""
    partitions = [part_entry("2026q3", n) for n in (1, 18, 36)]
    partitions.append(part_entry("2026q2", 18, records=11000))
    return {"results": {"drug": {"event": {"partitions": partitions}}}}


def test_quarter_parts_and_select():
    parts = bulk.quarter_parts(download_index(), "2026q3")

    assert [part["name"] for part in parts] == [
        "drug-event-0001-of-0036",
        "drug-event-0018-of-0036",
        "drug-event-0036-of-0036",
    ]
    assert parts[1] == {
        "url": f"{BASE}/2026q3/drug-event-0018-of-0036.json.zip",
        "name": "drug-event-0018-of-0036",
        "records": 12000,
    }

    assert bulk.select_parts(parts, "18") == [parts[1]]
    assert bulk.select_parts(parts, "36, 1") == [parts[0], parts[2]]
    assert bulk.select_parts(parts, "") == parts
    with pytest.raises(ValueError, match="99"):
        bulk.select_parts(parts, "99")
    with pytest.raises(ValueError):
        bulk.select_parts(parts, "eighteen")


def test_quarter_parts_of_an_unknown_quarter_is_empty():
    assert bulk.quarter_parts(download_index(), "2025q1") == []


def zip_of(document: dict | str, member="drug-event-0018-of-0036.json") -> bytes:
    text = document if isinstance(document, str) else json.dumps(document)
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr(member, text)
    return buffer.getvalue()


def test_iter_reports_streams_results():
    reports = [{"safetyreportid": "1"}, {"safetyreportid": "2", "patient": {"drug": []}}]
    data = zip_of({"meta": {"results": {"total": 2}}, "results": reports})

    streamed = bulk.iter_reports(data)

    assert iter(streamed) is streamed  # a generator: reports come one at a time
    assert list(streamed) == reports


class CountingReader:
    """Wraps a file-like object and counts the bytes read from it."""

    def __init__(self, inner, counter):
        self.inner = inner
        self.counter = counter

    def read(self, size=-1):
        data = self.inner.read(size)
        self.counter["bytes"] += len(data)
        return data

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.inner.close()


def bytes_read_before_the_first_report(monkeypatch, read_reports, document: str) -> int:
    """Run read_reports on a zip of `document`; count member bytes read by the first report."""
    zip_bytes = zip_of(document)  # built before the patch, which would also catch writes
    counter = {"bytes": 0}
    real_open = zipfile.ZipFile.open

    def counting_open(self, name, mode="r", *args, **kwargs):
        opened = real_open(self, name, mode, *args, **kwargs)
        return CountingReader(opened, counter) if mode == "r" else opened

    monkeypatch.setattr(zipfile.ZipFile, "open", counting_open)
    next(iter(read_reports(zip_bytes)))
    return counter["bytes"]


def big_document() -> str:
    reports = [{"safetyreportid": str(number), "note": "x" * 200} for number in range(20000)]
    return json.dumps({"meta": {}, "results": reports})


def load_whole_document(zip_bytes):
    """What iter_reports must NOT do: parse the whole document, then hand out items."""
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as archive:
        document = archive.open(archive.namelist()[0])
        yield from json.load(document)["results"]


def test_iter_reports_reads_only_a_little_of_the_document_for_the_first_report(monkeypatch):
    document = big_document()
    read = bytes_read_before_the_first_report(monkeypatch, bulk.iter_reports, document)
    assert read < len(document) / 10  # megabytes of JSON, but only a buffer was read


def test_the_streaming_check_catches_a_reader_that_loads_everything(monkeypatch):
    document = big_document()
    read = bytes_read_before_the_first_report(monkeypatch, load_whole_document, document)
    assert read >= len(document)  # so the check above really would fail for such a reader


def test_iter_reports_gives_numbers_json_can_write_back():
    # ijson reads decimals as Decimal by default, which json.dumps refuses.
    data = zip_of('{"meta": {}, "results": [{"weight": 61.5, "count": 3}]}')
    report = next(bulk.iter_reports(data))
    assert not isinstance(report["weight"], Decimal)
    assert json.loads(json.dumps(report)) == {"weight": 61.5, "count": 3}


def test_iter_reports_needs_exactly_one_json_file():
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr("a.json", "{}")
        archive.writestr("b.json", "{}")
    with pytest.raises(ValueError, match="one"):
        list(bulk.iter_reports(buffer.getvalue()))


def test_bulk_file_path_puts_each_part_under_its_quarter():
    names = Names("workspace", "crew_t2_")
    assert bulk.bulk_file_path(names, "2026q3", "drug-event-0018-of-0036") == (
        "/Volumes/workspace/crew_t2_bronze/landing/incoming/bulk/2026q3/"
        "drug-event-0018-of-0036.jsonl.gz"
    )


def test_verify_count_mismatch_raises():
    part = {"name": "drug-event-0018-of-0036", "records": 12000}
    bulk.verify_count(part, 12000)
    with pytest.raises(ValueError, match="drug-event-0018-of-0036") as raised:
        bulk.verify_count(part, 11999)
    assert "12000" in str(raised.value) and "11999" in str(raised.value)


class FakeResponse:
    def __init__(self, status_code=200, payload=None, content=b"", headers=None):
        self.status_code = status_code
        self._payload = payload
        self.content = content
        self.headers = headers or {}

    def json(self):
        return self._payload

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(f"{self.status_code} error", response=self)


def test_fetch_download_index_and_zip(monkeypatch):
    seen = []

    def get(url, params=None, timeout=None):
        seen.append(url)
        if url.endswith("download.json"):
            return FakeResponse(payload=download_index())
        return FakeResponse(content=b"zip bytes")

    monkeypatch.setattr(requests, "get", get)

    assert bulk.fetch_download_index() == download_index()
    assert bulk.fetch_zip("https://download.open.fda.gov/x.zip") == b"zip bytes"
    assert seen == ["https://api.fda.gov/download.json", "https://download.open.fda.gov/x.zip"]


def test_fetch_zip_retries_a_server_error(monkeypatch):
    monkeypatch.setattr(bulk.fetch_zip.retry, "sleep", lambda seconds: None)
    answers = [FakeResponse(503), FakeResponse(content=b"ok")]
    monkeypatch.setattr(requests, "get", lambda url, params=None, timeout=None: answers.pop(0))
    assert bulk.fetch_zip("https://download.open.fda.gov/x.zip") == b"ok"


def test_fetch_zip_backs_off_exponentially_after_a_server_error(monkeypatch):
    # Not the 60 seconds a 429 gets: a 5xx waits 2, 2, 4 like retry_like_ingest.
    _, waits = serve(monkeypatch, [
        FakeResponse(503),
        FakeResponse(503),
        FakeResponse(503),
        FakeResponse(content=b"ok"),
    ])
    assert bulk.fetch_zip("https://download.open.fda.gov/x.zip") == b"ok"
    assert waits == [2, 2, 4]


ZIP_URL = "https://download.open.fda.gov/x.zip"


def serve(monkeypatch, answers):
    """Make requests.get answer from `answers` in turn; return the request log and the waits."""
    requested = []
    waits = []
    monkeypatch.setattr(bulk.fetch_zip.retry, "sleep", waits.append)

    def get(url, params=None, timeout=None):
        requested.append(url)
        return answers.pop(0) if len(answers) > 1 else answers[0]

    monkeypatch.setattr(requests, "get", get)
    return requested, waits


def test_fetch_zip_waits_retry_after_on_429(monkeypatch):
    _, waits = serve(monkeypatch, [
        FakeResponse(429, headers={"Retry-After": "7"}),
        FakeResponse(content=b"ok"),
    ])
    assert bulk.fetch_zip(ZIP_URL) == b"ok"
    assert waits == [7]


def test_fetch_zip_429_without_retry_after_waits_a_minute(monkeypatch):
    _, waits = serve(monkeypatch, [FakeResponse(429), FakeResponse(content=b"ok")])
    assert bulk.fetch_zip(ZIP_URL) == b"ok"
    assert waits == [60]


def test_fetch_zip_caps_retry_after_at_five_minutes(monkeypatch):
    _, waits = serve(monkeypatch, [
        FakeResponse(429, headers={"Retry-After": "3600"}),
        FakeResponse(content=b"ok"),
    ])
    assert bulk.fetch_zip(ZIP_URL) == b"ok"
    assert waits == [300]


def test_fetch_zip_429_with_a_date_retry_after_waits_a_minute(monkeypatch):
    _, waits = serve(monkeypatch, [
        FakeResponse(429, headers={"Retry-After": "Wed, 21 Oct 2026 07:28:00 GMT"}),
        FakeResponse(content=b"ok"),
    ])
    assert bulk.fetch_zip(ZIP_URL) == b"ok"
    assert waits == [60]


def test_fetch_zip_gives_up_after_four_attempts(monkeypatch):
    requested, waits = serve(monkeypatch, [FakeResponse(429, headers={"Retry-After": "5"})])
    with pytest.raises(requests.HTTPError):
        bulk.fetch_zip(ZIP_URL)
    assert len(requested) == 4
    assert waits == [5, 5, 5]


def test_fetch_zip_429_with_a_digit_that_is_not_a_number_waits_a_minute(monkeypatch):
    # "²" passes str.isdigit() but int() cannot parse it.
    _, waits = serve(monkeypatch, [
        FakeResponse(429, headers={"Retry-After": "²"}),
        FakeResponse(content=b"ok"),
    ])
    assert bulk.fetch_zip(ZIP_URL) == b"ok"
    assert waits == [60]


def test_fetch_zip_caps_a_retry_after_with_thousands_of_digits(monkeypatch):
    # int() refuses a string of more than 4300 digits, so the cap must not rely on it.
    _, waits = serve(monkeypatch, [
        FakeResponse(429, headers={"Retry-After": "9" * 4301}),
        FakeResponse(content=b"ok"),
    ])
    assert bulk.fetch_zip(ZIP_URL) == b"ok"
    assert waits == [300]


def test_fetch_zip_does_not_retry_a_404(monkeypatch):
    requested, waits = serve(monkeypatch, [FakeResponse(404)])
    with pytest.raises(requests.HTTPError):
        bulk.fetch_zip(ZIP_URL)
    assert len(requested) == 1
    assert waits == []
