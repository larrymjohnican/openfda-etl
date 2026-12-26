"""Compare per-date counts in SQL Server with the Databricks silver tables.

    python -m lakehouse.reconcile
    python -m lakehouse.reconcile --markdown

Runs on the Beelink, because only there can it reach the SQL Server container. It only
reads: SQL Server through pyodbc, Databricks through lakehouse.dbsql. The SQL Server
password comes from airflow/.env at run time and is never printed.
"""
import subprocess
from datetime import date
from typing import NamedTuple


class Counts(NamedTuple):
    """How many reports, drug rows and reaction rows one day has."""

    reports: int
    drugs: int
    reactions: int


class Report(NamedTuple):
    """The result of comparing the two sides, all lists sorted by date."""

    shared: list[tuple[date, Counts, Counts]]  # (day, SQL Server counts, Databricks counts)
    differences: list[date]  # shared days whose counts are not equal
    only_sql: list[date]
    only_dbx: list[date]


def compare(sql: dict[date, Counts], dbx: dict[date, Counts]) -> Report:
    """Compare the days both sides have; list the days only one side has.

    A day on one side only is not a difference: the two sides do not have to cover the
    same range (SQL Server holds more history than the Databricks silver tables).
    """
    shared_days = sorted(sql.keys() & dbx.keys())
    shared = [(day, sql[day], dbx[day]) for day in shared_days]
    differences = [day for day, sql_counts, dbx_counts in shared if sql_counts != dbx_counts]
    return Report(
        shared=shared,
        differences=differences,
        only_sql=sorted(sql.keys() - dbx.keys()),
        only_dbx=sorted(dbx.keys() - sql.keys()),
    )


def to_markdown(report: Report) -> str:
    """The shared days as a Markdown table, for the README."""
    header = (
        "| date | reports (SQL Server) | reports (Databricks) | drugs (SQL Server) "
        "| drugs (Databricks) | reactions (SQL Server) | reactions (Databricks) | match |"
    )
    lines = [header, "| --- | --- | --- | --- | --- | --- | --- | --- |"]
    for day, sql_counts, dbx_counts in report.shared:
        match = "yes" if sql_counts == dbx_counts else "no"
        lines.append(
            f"| {day.isoformat()} | {sql_counts.reports} | {dbx_counts.reports} "
            f"| {sql_counts.drugs} | {dbx_counts.drugs} "
            f"| {sql_counts.reactions} | {dbx_counts.reactions} | {match} |"
        )
    return "\n".join(lines)


def read_env_value(path: str, key: str) -> str:
    """Read one KEY=value line from an env file and return the value.

    Only the value is returned and nothing is printed. A missing key raises KeyError that
    names the key, never the file's text, because the file holds secrets.
    """
    with open(path) as env_file:
        for line in env_file:
            name, separator, value = line.rstrip("\n").partition("=")
            if separator and name.strip() == key:
                return value
    raise KeyError(key)


def find_sqlserver_host(container: str = "openfda-airflow-sqlserver-1") -> str:
    """The container's address on its Docker network, from docker inspect.

    The SQL Server port is not published on the host, so the Beelink reaches it by the
    container's own address.
    """
    result = subprocess.run(
        ["docker", "inspect", "-f", "{{range .NetworkSettings.Networks}}{{.IPAddress}} {{end}}", container],
        capture_output=True,
        text=True,
        check=True,
    )
    addresses = result.stdout.split()
    if not addresses:
        raise RuntimeError(f"container {container} has no network address (is it running?)")
    return addresses[0]
