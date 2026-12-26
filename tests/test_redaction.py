"""The openFDA key must never reach stdout, stderr or a log, even when a request fails.

requests puts the full URL, including ?api_key=..., into the text of its errors, and
pipeline.ingest logs that text on every retry. pipeline/ may not be edited, so the
protection lives in lakehouse/jobs/common.py where every job can use it.
"""
import logging

import pytest
import requests

from lakehouse.jobs import common
from lakehouse.jobs.common import (
    RedactingFilter,
    redact,
    run_entry,
    use_api_key,
)

SENTINEL = "TEST_SENTINEL_KEY_123"


@pytest.fixture(autouse=True)
def clean_state(monkeypatch):
    """Forget any key and filter between tests."""
    monkeypatch.setattr(common, "_api_key", "")
    monkeypatch.delenv("OPENFDA_API_KEY", raising=False)
    yield
    for handler in logging.getLogger().handlers:
        for log_filter in [f for f in handler.filters if isinstance(f, RedactingFilter)]:
            handler.removeFilter(log_filter)


def test_redact_replaces_the_key_value():
    assert redact(f"key is {SENTINEL} ok", SENTINEL) == "key is *** ok"


def test_redact_replaces_any_api_key_query_value():
    text = "403 for url: https://api.fda.gov/drug/event.json?search=x&api_key=OTHERKEY&limit=1"
    assert "OTHERKEY" not in redact(text, "")
    assert "api_key=***&limit=1" in redact(text, "")


def test_redact_leaves_other_text_alone():
    assert redact("nothing secret here", SENTINEL) == "nothing secret here"


def test_redact_with_blank_secret_does_not_mangle_text():
    assert redact("abc", "") == "abc"


def test_filter_redacts_message_arguments_and_tracebacks(caplog):
    logger = logging.getLogger("redaction-test")
    caplog.handler.addFilter(RedactingFilter(SENTINEL))
    with caplog.at_level(logging.WARNING):
        logger.warning("retrying %s", f"https://x?api_key={SENTINEL}")
        try:
            raise RuntimeError(f"failed with {SENTINEL}")
        except RuntimeError:
            logger.exception("it broke")
    assert SENTINEL not in caplog.text
    for record in caplog.records:
        assert SENTINEL not in record.getMessage()


def test_use_api_key_sets_the_environment_variable_and_installs_the_filter(caplog, monkeypatch):
    use_api_key(SENTINEL)
    assert common.os.environ["OPENFDA_API_KEY"] == SENTINEL
    with caplog.at_level(logging.WARNING):
        logging.getLogger("later").warning("the key is %s", SENTINEL)
    assert SENTINEL not in caplog.text


class FakeResponse:
    def __init__(self, status_code):
        self.status_code = status_code


def failing_get(status_code):
    """A requests.get that fails like the real one: the URL, key included, is in the error."""

    def get(url, params=None, timeout=None):
        query = "&".join(f"{k}={v}" for k, v in (params or {}).items())
        raise requests.HTTPError(
            f"{status_code} Error for url: {url}?{query}", response=FakeResponse(status_code)
        )

    return get


@pytest.mark.parametrize("status_code", [403, 503])
def test_a_failed_api_call_never_shows_the_key(status_code, monkeypatch, capsys, caplog):
    from pipeline import ingest

    monkeypatch.setattr(requests, "get", failing_get(status_code))
    # 503 is retried; do not really wait between attempts.
    monkeypatch.setattr(ingest.fetch_reports.retry, "sleep", lambda seconds: None)

    use_api_key(SENTINEL)
    with caplog.at_level(logging.WARNING), pytest.raises(SystemExit) as raised:
        run_entry(lambda argv: ingest.fetch_reports("20260926", "20260926"), [])
    assert raised.value.code == 1

    captured = capsys.readouterr()
    assert SENTINEL not in captured.out
    assert SENTINEL not in captured.err
    assert SENTINEL not in caplog.text
    assert "***" in captured.err  # the error was still reported, just with the key hidden


def test_run_entry_returns_quietly_on_success():
    assert run_entry(lambda argv: 0, []) is None


def test_run_entry_exits_with_the_code_main_returns():
    with pytest.raises(SystemExit) as raised:
        run_entry(lambda argv: 3, [])
    assert raised.value.code == 3
