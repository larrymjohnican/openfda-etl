"""Gold transforms: weekly trends first, then the drug tables."""
from datetime import date

from gold_frames import Q3_END, Q3_START, make_events

from lakehouse import gold


def weekly_rows(spark, event_rows, start=Q3_START, end=Q3_END):
    events = make_events(spark, event_rows)
    return gold.weekly_trends(events, start, end).orderBy("week_start", "quarter").collect()


def test_weekly_trends_q3_has_14_buckets(spark):
    rows = weekly_rows(spark, [])
    assert len(rows) == 14
    assert rows[0].week_start == date(2026, 6, 29)
    assert rows[0].days_covered == 5
    assert rows[0].first_date == date(2026, 7, 1)
    assert not rows[0].is_full_week
    assert rows[-1].week_start == date(2026, 9, 28)
    assert rows[-1].days_covered == 3
    assert rows[-1].last_date == date(2026, 9, 30)
    assert not rows[-1].is_full_week
    middle = rows[1:-1]
    assert len(middle) == 12
    assert all(r.days_covered == 7 and r.is_full_week for r in middle)
    assert sum(r.days_covered for r in rows) == 92
    assert {r.quarter for r in rows} == {"2026-Q3"}


def test_week_crossing_quarter_is_split(spark):
    rows = weekly_rows(spark, [], start=date(2026, 9, 28), end=date(2026, 10, 4))
    assert [(r.week_start, r.quarter, r.days_covered) for r in rows] == [
        (date(2026, 9, 28), "2026-Q3", 3),
        (date(2026, 9, 28), "2026-Q4", 4),
    ]


def test_window_is_inclusive_and_bounded(spark):
    rows = weekly_rows(
        spark,
        [
            ("a", date(2026, 6, 30), "1", None, None),
            ("b", date(2026, 7, 1), "1", None, None),
            ("c", date(2026, 9, 30), "2", None, None),
            ("d", date(2026, 10, 1), "1", None, None),
        ],
    )
    assert sum(r.reports for r in rows) == 2
    assert rows[0].reports == 1
    assert rows[-1].reports == 1
    assert sum(r.serious_reports for r in rows) == 1


def test_weekly_trends_zero_weeks_have_rows(spark):
    rows = weekly_rows(spark, [])
    assert len(rows) == 14
    assert all(r.reports == 0 for r in rows)
    assert all(r.serious_reports == 0 for r in rows)
    assert all(r.serious_share is None for r in rows)


def test_weekly_serious_share_is_serious_over_reports(spark):
    rows = weekly_rows(
        spark,
        [
            ("a", date(2026, 7, 7), "1", None, None),
            ("b", date(2026, 7, 8), "2", None, None),
            ("c", date(2026, 7, 9), "1", None, None),
            ("d", date(2026, 7, 10), "2", None, None),
        ],
    )
    week = next(r for r in rows if r.week_start == date(2026, 7, 6))
    assert (week.reports, week.serious_reports) == (4, 2)
    assert week.serious_share == 0.5
