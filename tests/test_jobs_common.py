"""Job entry scripts get their parameters as --name=value strings from Databricks."""
import logging
import os
from datetime import date

import pytest

from lakehouse.config import Names
from lakehouse.jobs import common
from lakehouse.jobs.common import (
    coverage_from_args,
    exit_if_failed,
    load_api_key,
    names_from_args,
    parse_job_args,
)

OPTIONS = [
    "catalog",
    "schema_prefix",
    "start_date",
    "end_date",
    "quarter",
    "parts",
    "force",
    "coverage_start",
    "coverage_end",
    "min_reports",
    "max_days_per_run",
]


def test_every_option_defaults_to_blank():
    args = parse_job_args([])
    for option in OPTIONS:
        assert getattr(args, option) == ""


def test_options_are_read_as_strings():
    args = parse_job_args(["--catalog", "workspace", "--parts", "18", "--force=true"])
    assert args.catalog == "workspace"
    assert args.parts == "18"
    assert args.force == "true"


def test_names_from_args_builds_names():
    args = parse_job_args(["--catalog", "workspace", "--schema_prefix", "crew_t1_"])
    assert names_from_args(args) == Names("workspace", "crew_t1_")


def test_blank_prefix_means_no_prefix():
    args = parse_job_args(["--catalog", "openfda", "--schema_prefix", ""])
    assert names_from_args(args) == Names("openfda", "")


def test_coverage_from_args_reads_dates_and_min_reports():
    args = parse_job_args(["--coverage_start=2026-09-26", "--coverage_end=2026-09-27", "--min_reports=1"])
    assert coverage_from_args(args) == (date(2026, 9, 26), date(2026, 9, 27), 1)


def test_coverage_from_args_defaults_are_the_spec_window():
    # Blank means "not set": the spec's defaults are 2026-07-01 to 2026-09-30 and 100 reports.
    assert coverage_from_args(parse_job_args([])) == (date(2026, 7, 1), date(2026, 9, 30), 100)


@pytest.mark.parametrize(
    "argv",
    [
        ["--coverage_start=2026-09-28", "--coverage_end=2026-09-27"],
        ["--coverage_start=not-a-date"],
        ["--coverage_end=2026-13-01"],
        ["--min_reports=many"],
        ["--min_reports=0"],
    ],
)
def test_coverage_from_args_refuses_bad_values(argv):
    with pytest.raises(ValueError):
        coverage_from_args(parse_job_args(argv))


def test_success_does_not_call_exit():
    # Serverless runs scripts with exec(), and sys.exit(0) there counts as a failure.
    assert exit_if_failed(0) is None


def test_failure_exits_with_the_code():
    with pytest.raises(SystemExit) as raised:
        exit_if_failed(1)
    assert raised.value.code == 1


# ---- load_api_key: the secret is optional, and never printed -----------------------


class FakeDbutils:
    """Just enough of dbutils: secrets.get returns a value or raises, as Databricks does."""

    def __init__(self, value=None, error=None):
        self._value = value
        self._error = error
        self.secrets = self

    def get(self, scope, key):
        assert (scope, key) == ("openfda", "api_key")
        if self._error:
            raise self._error
        return self._value


@pytest.fixture
def clean_key_state(monkeypatch):
    monkeypatch.setattr(common, "_api_key", "")
    monkeypatch.delenv("OPENFDA_API_KEY", raising=False)
    yield
    for handler in logging.getLogger().handlers:
        for log_filter in [f for f in handler.filters if isinstance(f, common.RedactingFilter)]:
            handler.removeFilter(log_filter)


def test_api_key_present_is_loaded(clean_key_state):
    assert load_api_key(FakeDbutils("SECRET_VALUE")) is True
    assert os.environ["OPENFDA_API_KEY"] == "SECRET_VALUE"


def test_api_key_missing_runs_keyless(clean_key_state):
    fake = FakeDbutils(error=RuntimeError("Secret does not exist with scope: openfda"))
    assert load_api_key(fake) is False
    assert "OPENFDA_API_KEY" not in os.environ


def test_api_key_empty_runs_keyless(clean_key_state):
    assert load_api_key(FakeDbutils("")) is False
    assert "OPENFDA_API_KEY" not in os.environ


@pytest.mark.parametrize("secret", ["missing", "empty"])
def test_no_secret_drops_a_key_that_was_already_in_the_environment(
    clean_key_state, monkeypatch, secret
):
    # pipeline.ingest runs load_dotenv() on import, so a .env file or the cluster
    # environment can already hold a key. "Keyless" must mean no key is sent at all.
    monkeypatch.setenv("OPENFDA_API_KEY", "INHERITED_KEY")
    fake = FakeDbutils(error=RuntimeError("no secret")) if secret == "missing" else FakeDbutils("")

    assert load_api_key(fake) is False

    assert "OPENFDA_API_KEY" not in os.environ
