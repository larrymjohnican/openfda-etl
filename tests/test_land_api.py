"""The land_api job: which days it fetches, what it writes, and that it never shows the key."""
import gzip
import json
import logging
from datetime import date

import pytest
import requests

from lakehouse import openfda_api
from lakehouse.config import Names
from lakehouse.jobs import common, land_api
from pipeline import ingest

SENTINEL = "TEST_SENTINEL_KEY_123"
TODAY = date(2026, 12, 25)
BASE_ARGS = ["--catalog=workspace", "--schema_prefix=crew_t2_"]


class FakeDbutils:
    def __init__(self, value=None):
        self._value = value
        self.secrets = self

    def get(self, scope, key):
        if self._value is None:
            raise RuntimeError("Secret does not exist")
        return self._value


@pytest.fixture(autouse=True)
def clean_state(monkeypatch):
    """No key, no log filter, and no waiting between retries."""
    monkeypatch.setattr(common, "_api_key", "")
    monkeypatch.delenv("OPENFDA_API_KEY", raising=False)
    monkeypatch.setattr(ingest.fetch_reports.retry, "sleep", lambda seconds: None)
    yield
    for handler in logging.getLogger().handlers:
        for log_filter in [f for f in handler.filters if isinstance(f, common.RedactingFilter)]:
            handler.removeFilter(log_filter)


@pytest.fixture
def volume(tmp_path, monkeypatch):
    """Make the landing volume an ordinary temporary folder."""
    monkeypatch.setattr(Names, "landing_dir", property(lambda self: str(tmp_path)))
    return tmp_path


def read_lines(path):
    with gzip.open(path, "rt", encoding="utf-8") as handle:
        return [json.loads(line) for line in handle]


def fake_reports(monkeypatch, per_day):
    """Replace the report fetch; `per_day` maps YYYYMMDD to the reports of that day."""
    calls = []

    def fetch_all_for_window(start, end):
        assert start == end
        calls.append(start)
        return per_day.get(start, [])

    monkeypatch.setattr(ingest, "fetch_all_for_window", fetch_all_for_window)
    return calls


def test_land_api_never_prints_key(monkeypatch, capsys, caplog, volume):
    def get(url, params=None, timeout=None):
        query = "&".join(f"{k}={v}" for k, v in (params or {}).items())

        class Response:
            status_code = 403

        raise requests.HTTPError(f"403 Error for url: {url}?{query}", response=Response())

    monkeypatch.setattr(requests, "get", get)
    argv = [*BASE_ARGS, "--start_date=2026-09-26", "--end_date=2026-09-26"]

    with caplog.at_level(logging.WARNING), pytest.raises(SystemExit) as raised:
        common.run_entry(lambda args: land_api.main(args, FakeDbutils(SENTINEL), TODAY), argv)

    assert raised.value.code == 1
    captured = capsys.readouterr()
    assert SENTINEL not in captured.out
    assert SENTINEL not in captured.err
    assert SENTINEL not in caplog.text
    assert "***" in captured.err  # the failure was still reported, with the key hidden


def test_explicit_dates_land_every_day_even_one_already_landed(volume, monkeypatch):
    api = volume / "incoming" / "api"
    api.mkdir(parents=True)
    with gzip.open(api / "2026-09-26.jsonl.gz", "wt") as handle:
        handle.write('{"old": true}\n')
    calls = fake_reports(
        monkeypatch,
        {"20260926": [{"safetyreportid": "new"}], "20260927": [{"safetyreportid": "a"}, {"safetyreportid": "b"}]},
    )

    land_api.main([*BASE_ARGS, "--start_date=2026-09-26", "--end_date=2026-09-27"], FakeDbutils("k"), TODAY)

    assert calls == ["20260926", "20260927"]
    assert read_lines(api / "2026-09-26.jsonl.gz") == [{"safetyreportid": "new"}]  # replaced
    assert len(read_lines(api / "2026-09-27.jsonl.gz")) == 2


def test_an_empty_day_lands_no_file_and_succeeds(volume, monkeypatch, capsys):
    fake_reports(monkeypatch, {})

    result = land_api.main(
        [*BASE_ARGS, "--start_date=2026-12-01", "--end_date=2026-12-01"], FakeDbutils("k"), TODAY
    )

    assert result in (None, 0)
    assert not (volume / "incoming" / "api" / "2026-12-01.jsonl.gz").exists()
    assert "2026-12-01" in capsys.readouterr().out


def test_bad_dates_fail_before_any_api_call(volume, monkeypatch):
    def forbidden(*args, **kwargs):
        raise AssertionError("the API must not be called")

    monkeypatch.setattr(requests, "get", forbidden)
    monkeypatch.setattr(ingest, "fetch_all_for_window", forbidden)
    for start, end in [("2026-09-27", "2026-09-26"), ("2026-09-26", ""), ("2026-12-24", "2026-12-25")]:
        argv = [*BASE_ARGS, f"--start_date={start}", f"--end_date={end}"]
        with pytest.raises(ValueError):
            land_api.main(argv, FakeDbutils("k"), TODAY)


def test_automatic_run_fetches_only_days_with_data_oldest_first_up_to_the_cap(volume, monkeypatch):
    landed = volume / "incoming" / "bulk" / "2026q3"
    landed.mkdir(parents=True)
    (landed / "drug-event-0018-of-0036.jsonl.gz").write_bytes(b"")  # watermark 2026-09-30
    asked = []

    def fetch_daily_counts(start, end):
        asked.append((start, end))
        return {date(2026, 10, 3): 5, date(2026, 10, 1): 0, date(2026, 10, 2): 7, date(2026, 10, 4): 2}

    monkeypatch.setattr(openfda_api, "fetch_daily_counts", fetch_daily_counts)
    calls = fake_reports(monkeypatch, {"20261002": [{"id": 1}], "20261003": [{"id": 2}]})

    land_api.main([*BASE_ARGS, "--max_days_per_run=2"], FakeDbutils("k"), TODAY)

    assert asked == [(date(2026, 10, 1), date(2026, 12, 24))]  # one count call
    assert calls == ["20261002", "20261003"]
    api = volume / "incoming" / "api"
    assert sorted(path.name for path in api.iterdir()) == ["2026-10-02.jsonl.gz", "2026-10-03.jsonl.gz"]


def test_automatic_run_with_nothing_new_succeeds(volume, monkeypatch, capsys):
    api = volume / "incoming" / "api"
    api.mkdir(parents=True)
    (api / "2026-12-24.jsonl.gz").write_bytes(b"")
    monkeypatch.setattr(openfda_api, "fetch_daily_counts", lambda s, e: pytest.fail("no call"))

    assert land_api.main(BASE_ARGS, FakeDbutils("k"), TODAY) in (None, 0)
    assert "nothing to land" in capsys.readouterr().out


def test_automatic_run_with_no_data_in_the_window_succeeds(volume, monkeypatch, capsys):
    landed = volume / "incoming" / "bulk" / "2026q3"
    landed.mkdir(parents=True)
    (landed / "drug-event-0018-of-0036.jsonl.gz").write_bytes(b"")
    monkeypatch.setattr(openfda_api, "fetch_daily_counts", lambda s, e: {})
    fake_reports(monkeypatch, {})

    assert land_api.main(BASE_ARGS, FakeDbutils("k"), TODAY) in (None, 0)
    assert "nothing to land" in capsys.readouterr().out


def test_automatic_run_with_nothing_landed_asks_for_dates(volume):
    with pytest.raises(ValueError, match="pass start_date and end_date"):
        land_api.main(BASE_ARGS, FakeDbutils("k"), TODAY)


def test_a_missing_secret_runs_keyless_with_a_warning(volume, monkeypatch, caplog):
    fake_reports(monkeypatch, {"20260926": [{"id": 1}]})
    with caplog.at_level(logging.WARNING):
        land_api.main(
            [*BASE_ARGS, "--start_date=2026-09-26", "--end_date=2026-09-26"], FakeDbutils(None), TODAY
        )
    assert "without an API key" in caplog.text
    assert (volume / "incoming" / "api" / "2026-09-26.jsonl.gz").exists()


def test_keyless_run_sends_no_inherited_key(volume, monkeypatch):
    sent = []

    class NotFound:
        status_code = 404

    def get(url, params=None, timeout=None):
        sent.append(dict(params))
        return NotFound()

    monkeypatch.setenv("OPENFDA_API_KEY", "INHERITED_KEY")
    monkeypatch.setattr(requests, "get", get)

    land_api.main(
        [*BASE_ARGS, "--start_date=2026-09-26", "--end_date=2026-09-26"], FakeDbutils(None), TODAY
    )

    assert sent  # the run did call the API
    assert all("api_key" not in params for params in sent)


def test_max_days_per_run_must_be_a_positive_number(volume):
    for bad in ["0", "-1", "many"]:
        with pytest.raises(ValueError, match="max_days_per_run"):
            land_api.main([*BASE_ARGS, f"--max_days_per_run={bad}"], FakeDbutils("k"), TODAY)
