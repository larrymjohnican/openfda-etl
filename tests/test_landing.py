"""Landing helpers: which days to fetch, and how a day's reports become one file."""
import gzip
import json
from datetime import date

import pytest

from lakehouse import landing
from lakehouse.config import Names


def test_parse_date_range_rejects_bad_input():
    today = date(2026, 12, 25)
    # start after end
    with pytest.raises(ValueError):
        landing.parse_date_range("2026-09-27", "2026-09-26", today)
    # only one of the two
    with pytest.raises(ValueError):
        landing.parse_date_range("2026-09-26", "", today)
    with pytest.raises(ValueError):
        landing.parse_date_range("", "2026-09-26", today)
    # end is today: today's reports are still arriving, so the day is not final
    with pytest.raises(ValueError):
        landing.parse_date_range("2026-12-24", "2026-12-25", today)
    # not a date at all
    with pytest.raises(ValueError):
        landing.parse_date_range("26-09-2026", "2026-09-27", today)


def test_parse_date_range_blank_means_automatic():
    assert landing.parse_date_range("", "", date(2026, 12, 25)) is None


def test_parse_date_range_returns_the_dates():
    assert landing.parse_date_range("2026-09-26", "2026-09-27", date(2026, 12, 25)) == (
        date(2026, 9, 26),
        date(2026, 9, 27),
    )


def test_auto_window():
    today = date(2026, 12, 25)
    assert landing.auto_window(date(2026, 9, 30), today) == (date(2026, 10, 1), date(2026, 12, 24))
    # already landed up to yesterday: nothing to do
    assert landing.auto_window(date(2026, 12, 24), today) is None
    with pytest.raises(ValueError, match="pass start_date and end_date"):
        landing.auto_window(None, today)


def test_landed_watermark():
    assert landing.landed_watermark([date(2026, 9, 24), date(2026, 9, 30)], ["2026q3"]) == date(
        2026, 9, 30
    )
    # an API day after the quarter wins
    assert landing.landed_watermark([date(2026, 10, 5)], ["2026q3"]) == date(2026, 10, 5)
    # the newest quarter wins, whatever the order
    assert landing.landed_watermark([], ["2026q3", "2026q2"]) == date(2026, 9, 30)
    assert landing.landed_watermark([], ["2026q1"]) == date(2026, 3, 31)
    assert landing.landed_watermark([], []) is None


def test_days_to_fetch_caps_and_orders():
    counts = {date(2026, 10, 3): 5, date(2026, 10, 1): 0, date(2026, 10, 2): 7}
    assert landing.days_to_fetch(counts, 1) == [date(2026, 10, 2)]
    assert landing.days_to_fetch(counts, 14) == [date(2026, 10, 2), date(2026, 10, 3)]


def test_api_file_path_uses_the_date_as_the_name():
    names = Names("workspace", "crew_t2_")
    assert landing.api_file_path(names, date(2026, 9, 26)) == (
        "/Volumes/workspace/crew_t2_bronze/landing/incoming/api/2026-09-26.jsonl.gz"
    )


def test_write_jsonl_gz_round_trip(tmp_path):
    reports = [{"safetyreportid": "1", "n": [1, 2]}, {"safetyreportid": "2"}, {"a": "é"}]
    final = tmp_path / "incoming" / "api" / "2026-09-26.jsonl.gz"
    tmp_dir = tmp_path / "tmp"

    written = landing.write_jsonl_gz(iter(reports), str(final), str(tmp_dir))

    assert written == 3
    with gzip.open(final, "rt", encoding="utf-8") as handle:
        lines = handle.read().splitlines()
    assert [json.loads(line) for line in lines] == reports
    assert list(tmp_dir.iterdir()) == []


def test_write_jsonl_gz_replaces_an_existing_file(tmp_path):
    final = tmp_path / "day.jsonl.gz"
    landing.write_jsonl_gz([{"a": 1}, {"a": 2}], str(final), str(tmp_path / "tmp"))
    landing.write_jsonl_gz([{"a": 3}], str(final), str(tmp_path / "tmp"))
    with gzip.open(final, "rt") as handle:
        assert [json.loads(line) for line in handle] == [{"a": 3}]


def test_write_jsonl_gz_leaves_nothing_behind_when_the_reports_fail(tmp_path):
    def reports():
        yield {"a": 1}
        raise RuntimeError("download broke")

    final = tmp_path / "incoming" / "day.jsonl.gz"
    tmp_dir = tmp_path / "tmp"
    with pytest.raises(RuntimeError):
        landing.write_jsonl_gz(reports(), str(final), str(tmp_dir))
    assert not final.exists()
    assert list(tmp_dir.iterdir()) == []


def test_write_jsonl_gz_does_not_move_the_file_when_the_check_fails(tmp_path):
    def too_few(count):
        raise ValueError(f"expected 5 reports, wrote {count}")

    final = tmp_path / "incoming" / "part.jsonl.gz"
    tmp_dir = tmp_path / "tmp"
    with pytest.raises(ValueError, match="wrote 2"):
        landing.write_jsonl_gz([{"a": 1}, {"a": 2}], str(final), str(tmp_dir), check=too_few)
    assert not final.exists()
    assert list(tmp_dir.iterdir()) == []


def test_write_jsonl_gz_does_not_create_the_final_folder_when_the_check_fails(tmp_path):
    def refuse(count):
        raise ValueError("wrong count")

    final = tmp_path / "incoming" / "bulk" / "2026q3" / "part.jsonl.gz"
    with pytest.raises(ValueError):
        landing.write_jsonl_gz([{"a": 1}], str(final), str(tmp_path / "tmp"), check=refuse)
    assert not (tmp_path / "incoming").exists()


@pytest.fixture
def failing_replace(monkeypatch):
    """os.replace fails the way it does across two file systems."""

    def replace(source, destination):
        raise OSError(18, "Invalid cross-device link")

    monkeypatch.setattr(landing.os, "replace", replace)


def test_a_failed_move_leaves_no_file_and_no_scratch_file(tmp_path, failing_replace):
    final = tmp_path / "incoming" / "day.jsonl.gz"
    tmp_dir = tmp_path / "tmp"
    with pytest.raises(OSError):
        landing.write_jsonl_gz([{"a": 1}], str(final), str(tmp_dir))
    assert not final.exists()
    assert list(tmp_dir.iterdir()) == []


def test_a_failed_move_keeps_the_previously_landed_file_whole(tmp_path, failing_replace):
    final = tmp_path / "incoming" / "day.jsonl.gz"
    landing.os.makedirs(final.parent)
    with gzip.open(final, "wt") as handle:
        handle.write('{"good": true}\n')
    before = final.read_bytes()
    tmp_dir = tmp_path / "tmp"

    with pytest.raises(OSError):
        landing.write_jsonl_gz([{"a": 1}, {"a": 2}], str(final), str(tmp_dir))

    assert final.read_bytes() == before  # not truncated, not partly overwritten
    assert list(tmp_dir.iterdir()) == []


def test_list_landed_reads_the_incoming_folder(tmp_path, monkeypatch):
    api = tmp_path / "api"
    api.mkdir()
    (api / "2026-09-26.jsonl.gz").write_bytes(b"")
    (api / "2026-09-27.jsonl.gz").write_bytes(b"")
    (api / "notes.txt").write_bytes(b"")
    for folder in ["bulk/2026q3", "bulk/2026q2", "bulk/scratch"]:
        (tmp_path / folder).mkdir(parents=True)
    # A quarter counts as landed only when it holds a part file.
    (tmp_path / "bulk/2026q3/drug-event-0018-of-0036.jsonl.gz").write_bytes(b"")
    (tmp_path / "bulk/2026q2/drug-event-0001-of-0036.jsonl.gz").write_bytes(b"")
    (tmp_path / "bulk/scratch/drug-event-0001-of-0036.jsonl.gz").write_bytes(b"")
    monkeypatch.setattr(Names, "incoming_dir", property(lambda self: str(tmp_path)))

    api_dates, quarters = landing.list_landed(Names("workspace", "crew_t2_"))

    assert api_dates == [date(2026, 9, 26), date(2026, 9, 27)]
    assert quarters == ["2026q2", "2026q3"]


def test_an_empty_quarter_folder_is_not_landed(tmp_path, monkeypatch):
    (tmp_path / "bulk" / "2026q3").mkdir(parents=True)
    (tmp_path / "bulk" / "2026q2").mkdir(parents=True)
    (tmp_path / "bulk" / "2026q2" / "drug-event-0001-of-0036.jsonl.gz.tmp").write_bytes(b"")
    monkeypatch.setattr(Names, "incoming_dir", property(lambda self: str(tmp_path)))
    assert landing.list_landed(Names("workspace", "crew_t2_")) == ([], [])


def test_list_landed_with_nothing_landed_is_empty(tmp_path, monkeypatch):
    monkeypatch.setattr(Names, "incoming_dir", property(lambda self: str(tmp_path / "missing")))
    assert landing.list_landed(Names("workspace", "crew_t2_")) == ([], [])
