"""reconcile: compare per-date counts from SQL Server and Databricks silver."""
import subprocess
import sys
import types
from datetime import date

import pytest

from lakehouse import dbsql, reconcile
from lakehouse.config import PROD
from lakehouse.reconcile import (
    Counts,
    compare,
    databricks_counts,
    find_sqlserver_host,
    main,
    read_env_value,
    sqlserver_counts,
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


PASSWORD = "S3cret;pw}x"


class FakeCursor:
    def __init__(self, rows, log):
        self.rows = rows
        self.log = log

    def execute(self, sql):
        self.log["sql"] = sql

    def fetchall(self):
        return self.rows


class FakeConnection:
    def __init__(self, rows, log):
        self.rows = rows
        self.log = log

    def cursor(self):
        return FakeCursor(self.rows, self.log)

    def close(self):
        self.log["closed"] = True


def install_fake_pyodbc(monkeypatch, rows):
    log = {}
    fake = types.ModuleType("pyodbc")

    def connect(connection_string, **kwargs):
        log["connection_string"] = connection_string
        return FakeConnection(rows, log)

    fake.connect = connect
    monkeypatch.setitem(sys.modules, "pyodbc", fake)
    return log


def test_sqlserver_counts_reads_per_date_counts(monkeypatch):
    log = install_fake_pyodbc(monkeypatch, [(DAY_1, 1041, 3156, 2440)])
    assert sqlserver_counts("172.18.0.5", PASSWORD) == {DAY_1: COUNTS_1}
    connection_string = log["connection_string"]
    assert "ODBC Driver 18 for SQL Server" in connection_string
    assert "SERVER=172.18.0.5" in connection_string
    assert "DATABASE=FdaDB" in connection_string
    assert "UID=sa" in connection_string
    assert "TrustServerCertificate=yes" in connection_string
    # braces and semicolons in the password must not break the connection string
    assert "PWD={S3cret;pw}}x}" in connection_string
    assert log["sql"].lstrip().upper().startswith("SELECT")
    assert log["closed"]


def test_databricks_counts_asks_only_for_the_given_range(monkeypatch):
    seen = []

    def fake_query(sql):
        seen.append(sql)
        return [(DAY_1, 1041, 3156, 2440)]

    monkeypatch.setattr(dbsql, "query", fake_query)
    result = databricks_counts(PROD, DAY_1, date(2026, 9, 28))
    assert result == {DAY_1: COUNTS_1}
    assert len(seen) == 1
    for day in ("2026-09-26", "2026-09-27", "2026-09-28"):
        assert f"DATE '{day}'" in seen[0]
    assert "2026-09-25" not in seen[0]
    assert "2026-09-29" not in seen[0]
    assert "workspace.openfda_silver.adverse_events" in seen[0]


def write_env(tmp_path):
    env_file = tmp_path / ".env"
    env_file.write_text(f"OTHER=1\nFDA_DB_PASSWORD={PASSWORD}\n")
    return str(env_file)


@pytest.fixture
def sides(monkeypatch):
    """Fake both count readers; the test sets what each returns or raises."""
    state = {"sql": {DAY_1: COUNTS_1, DAY_2: COUNTS_2}, "dbx": {DAY_1: COUNTS_1, DAY_2: COUNTS_2}}
    state["hosts"] = []

    def fake_sql(host, password):
        state["hosts"].append(host)
        if isinstance(state["sql"], Exception):
            raise state["sql"]
        return state["sql"]

    def fake_dbx(names, first, last):
        state["range"] = (first, last)
        if isinstance(state["dbx"], Exception):
            raise state["dbx"]
        return state["dbx"]

    monkeypatch.setattr(reconcile, "sqlserver_counts", fake_sql)
    monkeypatch.setattr(reconcile, "databricks_counts", fake_dbx)
    monkeypatch.delenv("FDA_DB_HOST", raising=False)
    return state


def run_main(tmp_path, capsys, *extra):
    code = main(["--env-file", write_env(tmp_path), "--sql-host", "10.0.0.9", *extra])
    captured = capsys.readouterr()
    return code, captured.out + captured.err


def test_main_exit_0_when_shared_dates_match(sides, tmp_path, capsys):
    code, output = run_main(tmp_path, capsys)
    assert code == 0
    assert "2026-09-26" in output
    assert "differences: 0" in output
    assert PASSWORD not in output
    # Databricks is asked only about the days SQL Server covers
    assert sides["range"] == (DAY_1, DAY_2)


def test_main_exit_1_when_a_shared_date_differs(sides, tmp_path, capsys):
    sides["dbx"] = {DAY_1: COUNTS_1, DAY_2: COUNTS_2._replace(reactions=0)}
    code, output = run_main(tmp_path, capsys)
    assert code == 1
    assert "differences: 1" in output
    assert PASSWORD not in output


def test_main_one_sided_dates_do_not_fail_the_run(sides, tmp_path, capsys):
    sides["sql"] = {DAY_1: COUNTS_1, date(2026, 9, 25): COUNTS_2}
    code, output = run_main(tmp_path, capsys)
    assert code == 0
    assert "only in SQL Server: 2026-09-25" in output
    assert "only in Databricks: 2026-09-27" in output


@pytest.mark.parametrize("failing", ["sql", "dbx"])
def test_main_exit_2_when_one_side_raises_and_hides_the_password(sides, tmp_path, capsys, failing):
    escaped = PASSWORD.replace("}", "}}")
    sides[failing] = RuntimeError(f"login failed for PWD={{{escaped}}} ({PASSWORD})")
    code, output = run_main(tmp_path, capsys)
    assert code == 2
    assert PASSWORD not in output
    assert "RuntimeError" in output


def test_main_exit_2_when_the_env_file_lacks_the_password(sides, tmp_path, capsys):
    env_file = tmp_path / ".env"
    env_file.write_text("OTHER=1\n")
    code = main(["--env-file", str(env_file), "--sql-host", "10.0.0.9"])
    assert code == 2
    assert "FDA_DB_PASSWORD" in capsys.readouterr().err


def test_main_exit_2_when_there_is_nothing_to_compare(sides, tmp_path, capsys):
    sides["dbx"] = {}
    code, output = run_main(tmp_path, capsys)
    assert code == 2
    assert "no shared dates" in output


def test_main_markdown_prints_the_table(sides, tmp_path, capsys):
    code, output = run_main(tmp_path, capsys, "--markdown")
    assert code == 0
    assert "| 2026-09-26 | 1041 | 1041 | 3156 | 3156 | 2440 | 2440 | yes |" in output


def test_main_host_comes_from_flag_then_environment_then_docker(sides, tmp_path, capsys, monkeypatch):
    monkeypatch.setattr(reconcile, "find_sqlserver_host", lambda: "from-docker")
    env_path = write_env(tmp_path)
    main(["--env-file", env_path, "--sql-host", "from-flag"])
    monkeypatch.setenv("FDA_DB_HOST", "from-env")
    main(["--env-file", env_path])
    monkeypatch.delenv("FDA_DB_HOST")
    main(["--env-file", env_path])
    assert sides["hosts"] == ["from-flag", "from-env", "from-docker"]
