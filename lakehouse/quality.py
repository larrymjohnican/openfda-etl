"""Data quality checks on the gold tables (spec 6.7).

Each check returns a list of failure messages. check_gold joins them all; an
empty list means everything passed. The quality task (Task 6) raises when the
list is not empty, which fails the job and sends the email.

Messages start with the table name so a person reading the email knows where to look.
"""
from collections import Counter
from datetime import date

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from lakehouse import gold as gold_transforms  # check_gold has a parameter named gold

DRUG_REACTION = "drug_reaction_counts"
SERIOUS_OUTCOMES = "serious_outcomes_by_drug"
WEEKLY = "weekly_trends"

# Table -> columns that make up the key. A key must never be NULL.
KEYS = {
    DRUG_REACTION: ["drug_name", "reaction"],
    SERIOUS_OUTCOMES: ["drug_name"],
    WEEKLY: ["week_start", "quarter"],
}
# Table -> count columns. A count must never be negative or NULL.
COUNTS = {
    DRUG_REACTION: ["report_count"],
    SERIOUS_OUTCOMES: ["reports", "serious_reports", "death_reports", "hospitalization_reports"],
    WEEKLY: ["reports", "serious_reports"],
}
RATES = ["serious_rate", "death_rate", "hospitalization_rate"]


def outside_zero_to_one(column: str) -> Column:
    """True when the value is below 0, above 1 or NULL (NULL is not a valid rate)."""
    return F.coalesce(~F.col(column).between(0, 1), F.lit(True))


def check_keys_and_counts(table: str, df: DataFrame) -> list[str]:
    """Check 1: no NULL key, no negative or NULL count."""
    messages = []
    for column in KEYS[table]:
        bad = df.where(F.col(column).isNull()).count()
        if bad:
            messages.append(f"{table}: {bad} row(s) with NULL {column}")
    for column in COUNTS[table]:
        bad = df.where(F.coalesce(F.col(column) < 0, F.lit(True))).count()
        if bad:
            messages.append(f"{table}: {bad} row(s) with negative or NULL {column}")
    return messages


def check_serious_outcomes(df: DataFrame, min_reports: int) -> list[str]:
    """Check 2 for serious_outcomes_by_drug: rates 0 to 1, counts at most reports."""
    messages = []
    for column in RATES:
        bad = df.where(outside_zero_to_one(column)).count()
        if bad:
            messages.append(f"{SERIOUS_OUTCOMES}: {bad} row(s) with {column} outside 0 to 1")
    for column in ["serious_reports", "death_reports", "hospitalization_reports"]:
        bad = df.where(F.col(column) > F.col("reports")).count()
        if bad:
            messages.append(f"{SERIOUS_OUTCOMES}: {bad} row(s) with {column} greater than reports")
    bad = df.where(F.col("reports") < min_reports).count()
    if bad:
        messages.append(f"{SERIOUS_OUTCOMES}: {bad} row(s) with reports below min_reports ({min_reports})")
    return messages


def check_weekly_shares(df: DataFrame) -> list[str]:
    """Check 2 for weekly_trends: serious_share is 0 to 1, and NULL only when reports is 0."""
    messages = []
    bad = df.where(F.col("serious_share").isNotNull() & outside_zero_to_one("serious_share")).count()
    if bad:
        messages.append(f"{WEEKLY}: {bad} row(s) with serious_share outside 0 to 1")
    bad = df.where((F.col("reports") > 0) & F.col("serious_share").isNull()).count()
    if bad:
        messages.append(f"{WEEKLY}: {bad} row(s) with serious_share NULL on a week with reports")
    return messages


def check_pairs_trace_to_silver(
    events: DataFrame, drugs: DataFrame, reactions: DataFrame, drug_reaction: DataFrame, start: date, end: date
) -> list[str]:
    """Checks 3 and 5: every gold pair exists in silver, and gold is not empty when silver has pairs.

    The pairs silver supports are worked out again from silver. A gold pair
    missing from that set is an orphan (the anti-join).
    """
    silver_pairs = gold_transforms.drug_reaction_counts(events, drugs, reactions, start, end).select("drug_name", "reaction")
    messages = []
    orphans = drug_reaction.select("drug_name", "reaction").join(silver_pairs, ["drug_name", "reaction"], "left_anti")
    orphan_count = orphans.count()
    if orphan_count:
        messages.append(f"{DRUG_REACTION}: {orphan_count} (drug, reaction) pair(s) not found in silver for the window")
    if drug_reaction.count() == 0 and silver_pairs.count() > 0:
        messages.append(f"{DRUG_REACTION}: is empty but silver has suspect drugs with reactions in the window")
    return messages


def check_weekly_calendar(events: DataFrame, weekly: DataFrame, start: date, end: date) -> list[str]:
    """Check 4: one row per calendar bucket, reports and days add up."""
    messages = []
    expected = Counter((b["week_start"], b["quarter"]) for b in gold_transforms.weekly_buckets(start, end))
    actual = Counter((r.week_start, r.quarter) for r in weekly.select("week_start", "quarter").collect())
    missing = sorted((expected - actual).keys())
    extra = sorted((actual - expected).keys(), key=str)
    if missing:
        messages.append(f"{WEEKLY}: missing bucket(s) (week_start, quarter): {missing}")
    if extra:
        messages.append(f"{WEEKLY}: unexpected or duplicate bucket(s) (week_start, quarter): {extra}")

    totals = weekly.agg(F.sum("reports").alias("reports"), F.sum("days_covered").alias("days")).first()
    gold_reports = totals.reports or 0
    gold_days = totals.days or 0
    in_window = gold_transforms.events_in_window(events, start, end)
    silver_reports = in_window.select(F.countDistinct("safetyreportid")).first()[0]
    window_days = (end - start).days + 1
    if gold_reports != silver_reports:
        messages.append(f"{WEEKLY}: reports sum {gold_reports} does not match the silver report count {silver_reports}")
    if gold_days != window_days:
        messages.append(f"{WEEKLY}: days_covered sum {gold_days} does not match the {window_days} days in the window")
    return messages


def check_gold(
    events: DataFrame,
    drugs: DataFrame,
    reactions: DataFrame,
    gold: dict[str, DataFrame],
    start: date,
    end: date,
    min_reports: int,
) -> list[str]:
    """Run every check. Returns one message per failure, or [] when all pass.

    gold is keyed by the three table names (drug_reaction_counts,
    serious_outcomes_by_drug, weekly_trends).
    """
    drug_reaction = gold[DRUG_REACTION]
    serious = gold[SERIOUS_OUTCOMES]
    weekly = gold[WEEKLY]

    messages = []
    for table, df in gold.items():
        messages += check_keys_and_counts(table, df)
    messages += check_serious_outcomes(serious, min_reports)
    messages += check_weekly_shares(weekly)
    messages += check_pairs_trace_to_silver(events, drugs, reactions, drug_reaction, start, end)
    messages += check_weekly_calendar(events, weekly, start, end)
    return messages
