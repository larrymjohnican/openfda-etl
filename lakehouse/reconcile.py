"""Compare per-date counts in SQL Server with the Databricks silver tables.

    python -m lakehouse.reconcile
    python -m lakehouse.reconcile --markdown

Runs on the Beelink, because only there can it reach the SQL Server container. It only
reads: SQL Server through pyodbc, Databricks through lakehouse.dbsql. The SQL Server
password comes from airflow/.env at run time and is never printed.
"""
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
