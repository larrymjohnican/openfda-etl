"""Data quality checks on gold (spec 6.7): good data passes, each failure is named."""
from datetime import date

import pytest
from gold_frames import Q3_END, Q3_START, make_drugs, make_events, make_reactions
from pyspark.sql import functions as F

from lakehouse import gold, quality

MIN_REPORTS = 2


def silver_frames(spark):
    """Four reports, one outside the window. A has two window reports, B one."""
    events = make_events(
        spark,
        [
            ("e1", date(2026, 7, 2), "1", "1", None),
            ("e2", date(2026, 7, 8), "2", None, None),
            ("e3", date(2026, 8, 15), "1", None, "1"),
            ("e4", date(2026, 6, 15), "1", None, None),
        ],
    )
    drugs = make_drugs(
        spark,
        [
            ("e1", 0, None, "A", "1"),
            ("e2", 0, None, "A", "1"),
            ("e3", 0, None, "B", "1"),
            ("e3", 1, None, "A", "2"),
            ("e4", 0, None, "A", "1"),
        ],
    )
    reactions = make_reactions(
        spark,
        [("e1", 0, "Nausea"), ("e2", 0, "Nausea"), ("e3", 0, "Rash"), ("e4", 0, "Nausea")],
    )
    return events, drugs, reactions


def gold_tables(events, drugs, reactions):
    return {
        "drug_reaction_counts": gold.drug_reaction_counts(events, drugs, reactions, Q3_START, Q3_END),
        "serious_outcomes_by_drug": gold.serious_outcomes_by_drug(events, drugs, Q3_START, Q3_END, MIN_REPORTS),
        "weekly_trends": gold.weekly_trends(events, Q3_START, Q3_END),
    }


def run_checks(events, drugs, reactions, tables):
    # gold= by keyword, the name the Task 5 interface gives this argument.
    return quality.check_gold(events, drugs, reactions, gold=tables, start=Q3_START, end=Q3_END, min_reports=MIN_REPORTS)


def test_quality_passes_on_good_data(spark):
    events, drugs, reactions = silver_frames(spark)
    tables = gold_tables(events, drugs, reactions)
    assert tables["serious_outcomes_by_drug"].count() == 1  # the fixture really has a drug to check
    assert run_checks(events, drugs, reactions, tables) == []


def test_quality_passes_on_empty_window(spark):
    events, drugs, reactions = (
        make_events(spark, []),
        make_drugs(spark, []),
        make_reactions(spark, []),
    )
    tables = gold_tables(events, drugs, reactions)
    assert tables["weekly_trends"].count() == 14
    assert tables["drug_reaction_counts"].count() == 0
    assert run_checks(events, drugs, reactions, tables) == []


def week_of(day):
    return F.col("week_start") == F.lit(day)


def add_one_to_a_week(df):
    return df.withColumn("reports", F.when(week_of(date(2026, 7, 6)), F.col("reports") + 1).otherwise(F.col("reports")))


def null_share_on_busy_week(df):
    share = F.when(week_of(date(2026, 7, 6)), F.lit(None).cast("double")).otherwise(F.col("serious_share"))
    return df.withColumn("serious_share", share)


def add_ghost_pair(df):
    ghost = df.sparkSession.createDataFrame([("GHOST", "NOTHING", 1)], df.schema)
    return df.unionByName(ghost)


def add_cross_report_pair(df):
    # Drug B and reaction NAUSEA both occur in the window, but never on the same suspect report.
    pair = df.sparkSession.createDataFrame([("B", "NAUSEA", 1)], df.schema)
    return df.unionByName(pair)


# (case id, table to damage, how to damage it, text the message must contain)
FAILURES = [
    ("negative_count", "drug_reaction_counts", lambda df: df.withColumn("report_count", F.lit(-1)), "negative"),
    ("null_key", "drug_reaction_counts", lambda df: df.withColumn("drug_name", F.lit(None).cast("string")), "NULL"),
    ("rate_above_one", "serious_outcomes_by_drug", lambda df: df.withColumn("serious_rate", F.lit(1.2)), "serious_rate"),
    ("count_above_reports", "serious_outcomes_by_drug", lambda df: df.withColumn("death_reports", F.lit(99)), "death_reports"),
    ("below_min_reports", "serious_outcomes_by_drug", lambda df: df.withColumn("reports", F.lit(1)), "min_reports"),
    ("null_share_with_reports", "weekly_trends", null_share_on_busy_week, "serious_share"),
    ("share_above_one", "weekly_trends", lambda df: df.withColumn("serious_share", F.when(F.col("reports") > 0, F.lit(1.5))), "serious_share"),
    ("orphan_pair", "drug_reaction_counts", add_ghost_pair, "not found in silver"),
    ("orphan_pair_from_separate_reports", "drug_reaction_counts", add_cross_report_pair, "not found in silver"),
    ("reports_sum_off_by_one", "weekly_trends", add_one_to_a_week, "reports sum"),
    ("missing_bucket", "weekly_trends", lambda df: df.where(~week_of(date(2026, 7, 6))), "missing bucket"),
    ("duplicate_bucket", "weekly_trends", lambda df: df.unionByName(df.limit(1)), "unexpected or duplicate bucket"),
    ("days_sum_wrong", "weekly_trends", lambda df: df.withColumn("days_covered", F.lit(7)), "days_covered sum"),
    ("empty_drug_reaction_counts", "drug_reaction_counts", lambda df: df.limit(0), "is empty"),
]


@pytest.mark.parametrize("table, damage, expected", [f[1:] for f in FAILURES], ids=[f[0] for f in FAILURES])
def test_quality_catches_each_failure(spark, table, damage, expected):
    events, drugs, reactions = silver_frames(spark)
    tables = gold_tables(events, drugs, reactions)
    tables[table] = damage(tables[table])

    messages = run_checks(events, drugs, reactions, tables)

    assert any(expected in m and table in m for m in messages), messages
