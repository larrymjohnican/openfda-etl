"""reconcile: compare per-date counts from SQL Server and Databricks silver."""
import subprocess
from datetime import date

import pytest

from lakehouse.reconcile import (
    Counts,
    compare,
    find_sqlserver_host,
    read_env_value,
    to_markdown,
)

DAY_1 = date(2026, 9, 26)
DAY_2 = date(2026, 9, 27)
COUNTS_1 = Counts(reports=1041, drugs=3156, reactions=2440)
COUNTS_2 = Counts(reports=1150, drugs=2623, reactions=2589)


def test_compare_all_match():
    report = compare({DAY_1: COUNTS_1, DAY_2: COUNTS_2}, {DAY_2: COUNTS_2, DAY_1: COUNTS_1})
    assert report.shared == [(DAY_1, COUNTS_1, COUNTS_1), (DAY_2, COUNTS_2, COUNTS_2)]
    assert report.differences == []
    assert report.only_sql == []
    assert report.only_dbx == []


def test_compare_finds_difference():
    off_by_one = COUNTS_2._replace(drugs=COUNTS_2.drugs + 1)
    report = compare({DAY_1: COUNTS_1, DAY_2: COUNTS_2}, {DAY_1: COUNTS_1, DAY_2: off_by_one})
    assert report.differences == [DAY_2]
    assert [row[0] for row in report.shared] == [DAY_1, DAY_2]


def test_dates_on_one_side_are_listed_not_counted():
    only_sql_day = date(2026, 1, 5)
    only_dbx_day = date(2026, 12, 1)
    report = compare(
        {DAY_1: COUNTS_1, only_sql_day: COUNTS_2},
        {DAY_1: COUNTS_1, only_dbx_day: COUNTS_2},
    )
    assert report.only_sql == [only_sql_day]
    assert report.only_dbx == [only_dbx_day]
    assert report.differences == []
    assert [row[0] for row in report.shared] == [DAY_1]


def test_to_markdown_row():
    report = compare({DAY_1: COUNTS_1}, {DAY_1: COUNTS_1})
    lines = to_markdown(report).splitlines()
    assert lines[0] == (
        "| date | reports (SQL Server) | reports (Databricks) | drugs (SQL Server) "
        "| drugs (Databricks) | reactions (SQL Server) | reactions (Databricks) | match |"
    )
    assert lines[1].startswith("| ---")
    assert lines[2] == "| 2026-09-26 | 1041 | 1041 | 3156 | 3156 | 2440 | 2440 | yes |"


def test_to_markdown_says_no_on_a_difference():
    off_by_one = COUNTS_1._replace(drugs=COUNTS_1.drugs + 1)
    report = compare({DAY_1: COUNTS_1}, {DAY_1: off_by_one})
    assert to_markdown(report).splitlines()[2] == (
        "| 2026-09-26 | 1041 | 1041 | 3156 | 3157 | 2440 | 2440 | no |"
    )


def test_read_env_value(tmp_path):
    env_file = tmp_path / ".env"
    env_file.write_text("A=1\nFDA_DB_PASSWORD=x=y\n")
    assert read_env_value(str(env_file), "FDA_DB_PASSWORD") == "x=y"


def test_read_env_value_missing_key_raises_key_error_without_the_file_text(tmp_path):
    env_file = tmp_path / ".env"
    env_file.write_text("A=hunter2\n")
    with pytest.raises(KeyError) as caught:
        read_env_value(str(env_file), "FDA_DB_PASSWORD")
    assert "hunter2" not in str(caught.value)


def test_find_sqlserver_host_reads_docker_inspect(monkeypatch):
    calls = []

    def fake_run(command, **kwargs):
        calls.append(command)
        return subprocess.CompletedProcess(command, 0, stdout="172.18.0.5 \n", stderr="")

    monkeypatch.setattr(subprocess, "run", fake_run)
    assert find_sqlserver_host() == "172.18.0.5"
    assert calls[0][:2] == ["docker", "inspect"]
    assert "openfda-airflow-sqlserver-1" in calls[0]
