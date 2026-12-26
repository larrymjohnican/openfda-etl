"""The probe reports findings, hides the openFDA key, and names the packages it ran with."""
import logging
import re
from pathlib import Path

import pytest
import requests

from lakehouse import probe
from lakehouse.config import Names
from lakehouse.jobs import common

SENTINEL = "TEST_SENTINEL_KEY_456"
NAMES = Names("workspace", "crew_t1_")
RESOURCES = Path(__file__).parent.parent / "resources"
JOB_FILES = ["openfda_daily.job.yml", "openfda_backfill.job.yml", "openfda_probe.job.yml"]


@pytest.fixture(autouse=True)
def clean_key_state(monkeypatch):
    monkeypatch.setattr(common, "_api_key", "")
    monkeypatch.delenv("OPENFDA_API_KEY", raising=False)


def checks_by_label(spark=None):
    return dict(probe.build_checks(spark, NAMES))


def test_probe_has_one_check_per_finding():
    assert list(checks_by_label()) == [
        "versions",
        "dependencies",
        "secret",
        "openfda api",
        "bulk download",
        "auto loader",
    ]


def test_run_checks_prints_a_line_per_finding_and_counts_failures(capsys):
    def good():
        return "fine"

    def bad():
        raise RuntimeError("broken")

    failed = probe.run_checks([("one", good), ("two", bad)])
    lines = capsys.readouterr().out.splitlines()
    assert failed == 1
    assert lines == ["PASS one: fine", "FAIL two: RuntimeError: broken"]


def test_failed_api_probe_never_shows_the_key(monkeypatch, capsys, caplog):
    # The real wiring: the secret check loads the key, then the API check fails the way
    # requests fails, with the key inside the URL in the error text.
    def fake_load_api_key():
        common.use_api_key(SENTINEL)
        return True

    class Response:
        status_code = 403

    def failing_get(url, params=None, timeout=None):
        query = "&".join(f"{k}={v}" for k, v in (params or {}).items())
        raise requests.HTTPError(f"403 Error for url: {url}?{query}", response=Response())

    monkeypatch.setattr(probe, "load_api_key", fake_load_api_key)
    monkeypatch.setattr(requests, "get", failing_get)

    checks = checks_by_label()
    with caplog.at_level(logging.WARNING):
        failed = probe.run_checks([("secret", checks["secret"]), ("openfda api", checks["openfda api"])])

    captured = capsys.readouterr()
    assert failed == 1
    assert "FAIL openfda api" in captured.out
    assert "PASS secret: secret openfda/api_key is present" in captured.out
    assert SENTINEL not in captured.out + captured.err + caplog.text


def test_secret_check_fails_when_the_key_is_missing(monkeypatch):
    # land_api may run keyless, but the probe exists to prove the secret works.
    monkeypatch.setattr(probe, "load_api_key", lambda: False)
    with pytest.raises(RuntimeError, match="openfda/api_key"):
        probe.check_secret()


def test_dependency_check_names_the_four_packages():
    result = probe.check_dependencies()
    for package in ("requests", "tenacity", "python-dotenv", "ijson"):
        assert re.search(rf"{package}==\d", result)


def pinned_dependencies(job_file):
    """The dependency lines of a job's environment, such as 'requests==2.34.2'."""
    lines = (RESOURCES / job_file).read_text().splitlines()
    start = next(i for i, line in enumerate(lines) if line.strip() == "dependencies:")
    dependencies = []
    for line in lines[start + 1 :]:
        if not line.strip().startswith("- "):
            break
        dependencies.append(line.strip()[2:])
    return dependencies


@pytest.mark.parametrize("job_file", JOB_FILES)
def test_every_dependency_is_pinned_to_an_exact_version(job_file):
    dependencies = pinned_dependencies(job_file)
    assert {d.split("==")[0] for d in dependencies} == {"requests", "tenacity", "python-dotenv", "ijson"}
    for dependency in dependencies:
        assert re.fullmatch(r"[A-Za-z][\w.-]*==\d[\w.]*", dependency), dependency


def test_all_three_jobs_use_the_same_versions():
    versions = {job_file: sorted(pinned_dependencies(job_file)) for job_file in JOB_FILES}
    assert len({tuple(v) for v in versions.values()}) == 1, versions
