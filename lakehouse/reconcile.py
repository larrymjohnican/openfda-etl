"""Compare per-date counts in SQL Server with the Databricks silver tables.

    python -m lakehouse.reconcile
    python -m lakehouse.reconcile --markdown

Runs on the Beelink, because only there can it reach the SQL Server container. It only
reads: SQL Server through pyodbc, Databricks through lakehouse.dbsql. The SQL Server
password comes from airflow/.env at run time and is never printed.
"""
import argparse
import os
import subprocess
import sys
from datetime import date, timedelta
from typing import NamedTuple

from lakehouse import dbsql
from lakehouse.config import PROD, Names
from lakehouse.counts import silver_counts_sql

# One SELECT: reports per receivedate, with drugs and reactions counted per report first
# so the two child tables never multiply each other (same shape as silver_counts_sql).
SQLSERVER_COUNTS_SQL = """SELECT e.receivedate, COUNT(*) AS reports,
       SUM(ISNULL(d.n, 0)) AS drugs, SUM(ISNULL(r.n, 0)) AS reactions
FROM Adverse_Events AS e
LEFT JOIN (SELECT safetyreportid, COUNT(*) AS n FROM Event_Drugs GROUP BY safetyreportid) AS d
  ON d.safetyreportid = e.safetyreportid
LEFT JOIN (SELECT safetyreportid, COUNT(*) AS n FROM Event_Reactions GROUP BY safetyreportid) AS r
  ON r.safetyreportid = e.safetyreportid
WHERE e.receivedate IS NOT NULL
GROUP BY e.receivedate"""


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


def sqlserver_counts(host: str, password: str) -> dict[date, Counts]:
    """Per-date counts from the SQL Server FdaDB database, read-only.

    pyodbc is imported here so the tests and the rest of this module don't need it.
    """
    import pyodbc

    # A password with ; or } would break the connection string, so wrap it in braces
    # and double any closing brace.
    escaped = password.replace("}", "}}")
    connection_string = (
        "DRIVER={ODBC Driver 18 for SQL Server};"
        f"SERVER={host};DATABASE=FdaDB;UID=sa;PWD={{{escaped}}};"
        "TrustServerCertificate=yes"
    )
    connection = pyodbc.connect(connection_string, timeout=30)
    try:
        cursor = connection.cursor()
        cursor.execute(SQLSERVER_COUNTS_SQL)
        return {day: Counts(int(r), int(d), int(x)) for day, r, d, x in cursor.fetchall()}
    finally:
        connection.close()


def databricks_counts(names: Names, first: date, last: date) -> dict[date, Counts]:
    """Per-date counts from Databricks silver for every day from first to last.

    Silver also holds old cases from the bulk files (receivedates back to 1996), so asking
    for every date would list thousands of days SQL Server never had. The caller passes
    SQL Server's first and last date; a day silver has inside that range and SQL Server
    lacks still shows up as "only in Databricks".
    """
    days = [first + timedelta(days=offset) for offset in range((last - first).days + 1)]
    rows = dbsql.query(silver_counts_sql(names, days))
    return {day: Counts(int(r), int(d), int(x)) for day, r, d, x in rows}


def format_report(report: Report) -> str:
    """A plain-text table of the shared days, then a summary."""
    lines = ["date        reports (sql/dbx)  drugs (sql/dbx)  reactions (sql/dbx)  match"]
    for day, sql_counts, dbx_counts in report.shared:
        match = "yes" if sql_counts == dbx_counts else "NO"
        lines.append(
            f"{day.isoformat()}  "
            f"{sql_counts.reports}/{dbx_counts.reports}  "
            f"{sql_counts.drugs}/{dbx_counts.drugs}  "
            f"{sql_counts.reactions}/{dbx_counts.reactions}  {match}"
        )
    lines.append("")
    lines.append(f"shared dates: {len(report.shared)}, differences: {len(report.differences)}")
    lines.append("only in SQL Server: " + (", ".join(d.isoformat() for d in report.only_sql) or "none"))
    lines.append("only in Databricks: " + (", ".join(d.isoformat() for d in report.only_dbx) or "none"))
    return "\n".join(lines)


def _hide(text: str, password: str | None) -> str:
    """Replace the password, plain or brace-escaped, so an error message can't leak it."""
    if not password:
        return text
    return text.replace(password, "***").replace(password.replace("}", "}}"), "***")


def main(argv: list[str]) -> int:
    """Exit 0 if shared dates all match, 1 if any differ, 2 on any error."""
    parser = argparse.ArgumentParser(description="Compare SQL Server and Databricks silver counts by date.")
    parser.add_argument("--catalog", default=PROD.catalog)
    parser.add_argument("--schema-prefix", default=PROD.prefix)
    parser.add_argument("--env-file", default="airflow/.env", help="file holding FDA_DB_PASSWORD")
    parser.add_argument("--sql-host", help="SQL Server address; else FDA_DB_HOST, else docker inspect")
    parser.add_argument("--markdown", action="store_true", help="print the table as Markdown")
    args = parser.parse_args(argv)

    password = None
    try:
        names = Names(args.catalog, args.schema_prefix)
        password = read_env_value(args.env_file, "FDA_DB_PASSWORD")
        host = args.sql_host or os.environ.get("FDA_DB_HOST") or find_sqlserver_host()
        sql = sqlserver_counts(host, password)
        if not sql:
            raise RuntimeError("SQL Server has no reports to compare")
        dbx = databricks_counts(names, min(sql), max(sql))
        report = compare(sql, dbx)
        if not report.shared:
            raise RuntimeError("no shared dates between SQL Server and Databricks")
    except KeyError as error:
        print(f"error: {error.args[0]} not found in {args.env_file}", file=sys.stderr)
        return 2
    except Exception as error:  # noqa: BLE001  any failure on either side is exit code 2
        print(f"error: {type(error).__name__}: {_hide(str(error), password)}", file=sys.stderr)
        return 2

    print(to_markdown(report) if args.markdown else format_report(report))
    return 1 if report.differences else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
