"""The land_bulk job: one JSON Lines file per part, skipped when present, counted."""
import gzip
import io
import json
import zipfile

import pytest

from lakehouse import bulk, landing
from lakehouse.config import Names
from lakehouse.jobs import common, land_bulk

BASE = "https://download.open.fda.gov/drug/event"
BASE_ARGS = ["--catalog=workspace", "--schema_prefix=crew_t2_"]


def index_with(records):
    partitions = [
        {"file": f"{BASE}/2026q3/drug-event-{n:04d}-of-0036.json.zip", "records": records}
        for n in (3, 18)
    ]
    return {"results": {"drug": {"event": {"partitions": partitions}}}}


def zip_of(reports):
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr("part.json", json.dumps({"meta": {}, "results": reports}))
    return buffer.getvalue()


@pytest.fixture
def volume(tmp_path, monkeypatch):
    monkeypatch.setattr(Names, "landing_dir", property(lambda self: str(tmp_path)))
    return tmp_path


@pytest.fixture
def downloads(monkeypatch):
    """Fake openFDA: a download index with 2 records per part, and a zip for every URL."""
    downloaded = []
    monkeypatch.setattr(bulk, "fetch_download_index", lambda: index_with(2))

    def fetch_zip(url):
        downloaded.append(url)
        return zip_of([{"safetyreportid": "a"}, {"safetyreportid": "b"}])

    monkeypatch.setattr(bulk, "fetch_zip", fetch_zip)
    return downloaded


def part_file(volume, number):
    return volume / "incoming" / "bulk" / "2026q3" / f"drug-event-{number:04d}-of-0036.jsonl.gz"


def test_lands_the_selected_part_and_nothing_else(volume, downloads):
    land_bulk.main([*BASE_ARGS, "--quarter=2026q3", "--parts=18"])

    assert downloads == [f"{BASE}/2026q3/drug-event-0018-of-0036.json.zip"]
    with gzip.open(part_file(volume, 18), "rt") as handle:
        assert [json.loads(line) for line in handle] == [{"safetyreportid": "a"}, {"safetyreportid": "b"}]
    assert not part_file(volume, 3).exists()


def test_blank_quarter_means_2026q3_and_blank_parts_means_all(volume, downloads):
    land_bulk.main(BASE_ARGS)
    assert part_file(volume, 3).exists() and part_file(volume, 18).exists()


def test_a_landed_part_is_skipped_unless_forced(volume, downloads):
    part_file(volume, 18).parent.mkdir(parents=True)
    with gzip.open(part_file(volume, 18), "wt") as handle:
        handle.write('{"old": true}\n')

    land_bulk.main([*BASE_ARGS, "--parts=18"])
    assert downloads == []  # not even downloaded
    with gzip.open(part_file(volume, 18), "rt") as handle:
        assert handle.read() == '{"old": true}\n'

    land_bulk.main([*BASE_ARGS, "--parts=18", "--force=true"])
    assert len(downloads) == 1
    with gzip.open(part_file(volume, 18), "rt") as handle:
        assert len(handle.read().splitlines()) == 2


def test_a_count_mismatch_fails_and_lands_no_file(volume, monkeypatch, downloads):
    monkeypatch.setattr(bulk, "fetch_download_index", lambda: index_with(12000))

    with pytest.raises(ValueError, match="drug-event-0018-of-0036"):
        land_bulk.main([*BASE_ARGS, "--parts=18"])

    assert not part_file(volume, 18).exists()  # a short file must not be picked up or skipped later
    assert list((volume / "tmp").iterdir()) == []
    # A failed first part must not make the quarter look landed to the daily watermark.
    names = Names("workspace", "crew_t2_")
    assert landing.list_landed(names) == ([], [])
    assert landing.landed_watermark(*landing.list_landed(names)) is None


def test_a_landed_part_makes_its_quarter_count_for_the_watermark(volume, downloads):
    land_bulk.main([*BASE_ARGS, "--parts=18"])
    assert landing.list_landed(Names("workspace", "crew_t2_")) == ([], ["2026q3"])


def test_unknown_part_and_bad_quarter_fail_before_any_download(volume, downloads):
    with pytest.raises(ValueError, match="99"):
        land_bulk.main([*BASE_ARGS, "--parts=99"])
    with pytest.raises(ValueError, match="quarter"):
        land_bulk.main([*BASE_ARGS, "--quarter=Q3-2026"])
    assert downloads == []


def test_a_quarter_openfda_does_not_list_fails(volume, downloads):
    with pytest.raises(ValueError, match="2025q1"):
        land_bulk.main([*BASE_ARGS, "--quarter=2025q1"])


def test_an_error_goes_through_run_entry_with_exit_1(volume, downloads, capsys):
    with pytest.raises(SystemExit) as raised:
        common.run_entry(land_bulk.main, [*BASE_ARGS, "--parts=99"])
    assert raised.value.code == 1
    assert "no part 99" in capsys.readouterr().err
