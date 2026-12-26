"""counts: per-date silver counts, formatted the way the live checks compare them."""
from datetime import date

import pytest

from lakehouse.config import Names
from lakehouse.counts import format_counts, parse_dates, silver_counts_sql
from lakehouse.dbsql import check_read_only

NAMES = Names("workspace", "crew_t6_")
DATES = [date(2026, 9, 26), date(2026, 9, 27)]


def test_format_counts_sorts_by_date_and_prints_one_line_each():
    rows = [
        (date(2026, 9, 27), 1150, 2623, 2589),
        (date(2026, 9, 26), 1041, 3156, 2440),
    ]
    assert format_counts(rows) == "2026-09-26 1041 3156 2440\n2026-09-27 1150 2623 2589"


def test_format_counts_of_no_rows_is_empty():
    assert format_counts([]) == ""


def test_silver_counts_sql_names_tables():
    sql = silver_counts_sql(NAMES, DATES)
    for table in ("adverse_events", "event_drugs", "event_reactions"):
        assert f"workspace.crew_t6_silver.{table}" in sql
    assert "2026-09-26" in sql
    assert "2026-09-27" in sql


def test_silver_counts_sql_is_accepted_by_the_read_only_guard():
    # The counts CLI runs it through lakehouse.dbsql, which refuses anything that writes.
    check_read_only(silver_counts_sql(NAMES, DATES))


def test_parse_dates_reads_a_comma_separated_list():
    assert parse_dates("2026-09-26,2026-09-27") == DATES


@pytest.mark.parametrize("text", ["", "2026-09-26,", "26-09-2026", "2026-13-01", "2026-09-26'; DROP TABLE x"])
def test_parse_dates_refuses_anything_but_iso_dates(text):
    # The dates are written into SQL text, so a bad one must stop here.
    with pytest.raises(ValueError):
        parse_dates(text)
