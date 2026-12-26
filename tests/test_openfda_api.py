"""fetch_daily_counts: one count call that says which days have reports."""
from datetime import date

import pytest
import requests

from lakehouse import openfda_api


class FakeResponse:
    def __init__(self, status_code=200, payload=None):
        self.status_code = status_code
        self._payload = payload or {}

    def json(self):
        return self._payload

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(f"{self.status_code} error", response=self)


@pytest.fixture(autouse=True)
def no_key_and_no_waiting(monkeypatch):
    monkeypatch.delenv("OPENFDA_API_KEY", raising=False)
    # A retried call must not really sleep between attempts.
    monkeypatch.setattr(openfda_api.fetch_daily_counts.retry, "sleep", lambda seconds: None)


def test_fetch_daily_counts_parses_and_handles_404(monkeypatch):
    monkeypatch.setattr(
        requests,
        "get",
        lambda url, params=None, timeout=None: FakeResponse(
            200, {"results": [{"time": "20261001", "count": 12}]}
        ),
    )
    assert openfda_api.fetch_daily_counts(date(2026, 10, 1), date(2026, 10, 3)) == {
        date(2026, 10, 1): 12
    }

    monkeypatch.setattr(
        requests, "get", lambda url, params=None, timeout=None: FakeResponse(404)
    )
    assert openfda_api.fetch_daily_counts(date(2026, 10, 1), date(2026, 10, 3)) == {}


def test_fetch_daily_counts_asks_for_a_count_by_receivedate(monkeypatch):
    seen = {}

    def get(url, params=None, timeout=None):
        seen["url"] = url
        seen["params"] = params
        return FakeResponse(200, {"results": []})

    monkeypatch.setattr(requests, "get", get)
    openfda_api.fetch_daily_counts(date(2026, 10, 1), date(2026, 10, 3))

    assert seen["url"] == "https://api.fda.gov/drug/event.json"
    assert seen["params"]["search"] == "receivedate:[20261001 TO 20261003]"
    assert seen["params"]["count"] == "receivedate"
    assert "api_key" not in seen["params"]


def test_fetch_daily_counts_sends_the_key_when_set(monkeypatch):
    seen = {}

    def get(url, params=None, timeout=None):
        seen["params"] = params
        return FakeResponse(200, {"results": []})

    monkeypatch.setenv("OPENFDA_API_KEY", "SOME_KEY")
    monkeypatch.setattr(requests, "get", get)
    openfda_api.fetch_daily_counts(date(2026, 10, 1), date(2026, 10, 3))
    assert seen["params"]["api_key"] == "SOME_KEY"


def test_fetch_daily_counts_retries_a_server_error(monkeypatch):
    answers = [FakeResponse(503), FakeResponse(200, {"results": [{"time": "20261001", "count": 1}]})]
    calls = []

    def get(url, params=None, timeout=None):
        calls.append(url)
        return answers[len(calls) - 1]

    monkeypatch.setattr(requests, "get", get)
    assert openfda_api.fetch_daily_counts(date(2026, 10, 1), date(2026, 10, 1)) == {
        date(2026, 10, 1): 1
    }
    assert len(calls) == 2


def test_fetch_daily_counts_does_not_retry_a_client_error(monkeypatch):
    calls = []

    def get(url, params=None, timeout=None):
        calls.append(url)
        return FakeResponse(403)

    monkeypatch.setattr(requests, "get", get)
    with pytest.raises(requests.HTTPError):
        openfda_api.fetch_daily_counts(date(2026, 10, 1), date(2026, 10, 1))
    assert len(calls) == 1
