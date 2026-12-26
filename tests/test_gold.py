"""Gold transforms: weekly trends first, then the drug tables."""
from datetime import date, timedelta

from gold_frames import Q3_END, Q3_START, make_drugs, make_events, make_reactions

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


def test_split_week_reports_go_to_their_own_quarter(spark):
    # Sep 30 is Q3 and Oct 1 is Q4, in the same Monday week. Each report counts once, in its own quarter.
    rows = weekly_rows(
        spark,
        [
            ("a", date(2026, 9, 30), "1", None, None),
            ("b", date(2026, 9, 30), "2", None, None),
            ("c", date(2026, 10, 1), "2", None, None),
        ],
        start=date(2026, 9, 28),
        end=date(2026, 10, 4),
    )
    q3, q4 = rows
    assert (q3.quarter, q3.reports, q3.serious_reports, q3.serious_share) == ("2026-Q3", 2, 1, 0.5)
    assert (q4.quarter, q4.reports, q4.serious_reports, q4.serious_share) == ("2026-Q4", 1, 0, 0.0)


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


def day(n):
    """A date inside the Q3 window, n days after July 1."""
    return date(2026, 7, 1) + timedelta(days=n)


def drug_reaction_rows(spark, event_rows, drug_rows, reaction_rows, start=Q3_START, end=Q3_END):
    events = make_events(spark, event_rows)
    drugs = make_drugs(spark, drug_rows)
    reactions = make_reactions(spark, reaction_rows)
    result = gold.drug_reaction_counts(events, drugs, reactions, start, end)
    return {(r.drug_name, r.reaction): r.report_count for r in result.collect()}, result


def test_drug_names_are_normalized(spark):
    events = [(f"r{i}", day(i), "2", None, None) for i in range(3)]
    drugs = [
        ("r0", 0, "ignored", " aspirin ", "1"),
        ("r1", 0, "ignored", "ASPIRIN", "1"),
        ("r2", 0, "Aspirin", None, "1"),
    ]
    reactions = [(f"r{i}", 0, "Nausea") for i in range(3)]
    counts, result = drug_reaction_rows(spark, events, drugs, reactions)
    assert counts == {("ASPIRIN", "NAUSEA"): 3}
    assert result.columns == ["drug_name", "reaction", "report_count"]


def test_only_suspect_drugs_counted(spark):
    events = [(f"r{i}", day(i), "2", None, None) for i in range(3)]
    drugs = [
        ("r0", 0, None, "SUSPECT", "1"),
        ("r1", 0, None, "CONCOMITANT", "2"),
        ("r2", 0, None, "INTERACTING", "3"),
    ]
    reactions = [(f"r{i}", 0, "Rash") for i in range(3)]
    counts, _ = drug_reaction_rows(spark, events, drugs, reactions)
    assert counts == {("SUSPECT", "RASH"): 1}


def test_report_counts_are_distinct_reports(spark):
    # One report lists the drug twice and the reaction twice: it still counts once.
    events = [("r0", day(0), "2", None, None)]
    drugs = [("r0", 0, None, "Aspirin", "1"), ("r0", 1, None, " aspirin", "1")]
    reactions = [("r0", 0, "Nausea"), ("r0", 1, "nausea ")]
    counts, _ = drug_reaction_rows(spark, events, drugs, reactions)
    assert counts == {("ASPIRIN", "NAUSEA"): 1}


def test_drug_reaction_counts_respect_the_window(spark):
    events = [("in", day(0), "2", None, None), ("out", date(2026, 10, 1), "2", None, None)]
    drugs = [("in", 0, None, "A", "1"), ("out", 0, None, "A", "1")]
    reactions = [("in", 0, "Rash"), ("out", 0, "Rash")]
    counts, _ = drug_reaction_rows(spark, events, drugs, reactions)
    assert counts == {("A", "RASH"): 1}


def test_serious_outcomes_min_reports_and_rates(spark):
    # BIG has 100 reports (40 serious, 10 deaths, 20 hospitalizations); SMALL has 99.
    event_rows, drug_rows = [], []
    for i in range(100):
        serious = "1" if i < 40 else "2"
        death = "1" if i < 10 else None
        hosp = "1" if i < 20 else None
        event_rows.append((f"big{i}", day(i % 90), serious, death, hosp))
        drug_rows.append((f"big{i}", 0, None, "big", "1"))
    for i in range(99):
        event_rows.append((f"small{i}", day(i % 90), "1", None, None))
        drug_rows.append((f"small{i}", 0, None, "small", "1"))
    events = make_events(spark, event_rows)
    drugs = make_drugs(spark, drug_rows)

    result = gold.serious_outcomes_by_drug(events, drugs, Q3_START, Q3_END, 100)
    rows = result.collect()

    assert result.columns == [
        "drug_name", "reports", "serious_reports", "death_reports",
        "hospitalization_reports", "serious_rate", "death_rate", "hospitalization_rate",
    ]  # fmt: skip
    assert len(rows) == 1
    big = rows[0]
    assert big.drug_name == "BIG"
    assert (big.reports, big.serious_reports, big.death_reports, big.hospitalization_reports) == (100, 40, 10, 20)
    assert (big.serious_rate, big.death_rate, big.hospitalization_rate) == (0.4, 0.1, 0.2)
