"""reconcile: compare per-date counts from SQL Server and Databricks silver."""
from datetime import date

from lakehouse.reconcile import Counts, compare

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
