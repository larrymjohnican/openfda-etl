"""Gold writer: rebuild the three gold tables from silver, and run the quality checks.

The transforms (lakehouse/gold.py) and the checks (lakehouse/quality.py) are pure and
tested locally. This module reads the silver tables, passes them in, and saves what comes
back. Gold is rebuilt in full every run, so it is always a function of silver alone.
"""
from datetime import date

from pyspark.sql import DataFrame, SparkSession

from lakehouse import gold, quality
from lakehouse.config import Names


def build_gold(
    events: DataFrame, drugs: DataFrame, reactions: DataFrame, start: date, end: date, min_reports: int
) -> dict[str, DataFrame]:
    """The three gold tables as DataFrames, keyed by table name."""
    return {
        quality.DRUG_REACTION: gold.drug_reaction_counts(events, drugs, reactions, start, end),
        quality.SERIOUS_OUTCOMES: gold.serious_outcomes_by_drug(events, drugs, start, end, min_reports),
        quality.WEEKLY: gold.weekly_trends(events, start, end),
    }


def read_silver(spark: SparkSession, names: Names) -> tuple[DataFrame, DataFrame, DataFrame]:
    """The silver tables gold and the checks read: events, drugs, reactions."""
    return (
        spark.table(names.table("silver", "adverse_events")),
        spark.table(names.table("silver", "event_drugs")),
        spark.table(names.table("silver", "event_reactions")),
    )


def run_gold(spark: SparkSession, names: Names, start: date, end: date, min_reports: int) -> None:
    """Overwrite the three gold tables.

    overwriteSchema lets a change in the transforms replace a table's columns instead of
    failing against the old schema, which is safe because gold is rebuilt in full anyway.
    """
    events, drugs, reactions = read_silver(spark, names)
    for table, frame in build_gold(events, drugs, reactions, start, end, min_reports).items():
        (
            frame.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(names.table("gold", table))
        )
        print(f"gold: wrote {names.table('gold', table)}")


def raise_if_failed(messages: list[str]) -> None:
    """Raise RuntimeError listing every failure message; do nothing when there are none."""
    if messages:
        raise RuntimeError("data quality checks failed:\n" + "\n".join(f"- {m}" for m in messages))


def run_quality(spark: SparkSession, names: Names, start: date, end: date, min_reports: int) -> None:
    """Check the saved gold tables against silver; raise if any check fails.

    The tables are read back from storage, so what is checked is what a dashboard sees.
    """
    events, drugs, reactions = read_silver(spark, names)
    saved = {
        table: spark.table(names.table("gold", table))
        for table in (quality.DRUG_REACTION, quality.SERIOUS_OUTCOMES, quality.WEEKLY)
    }
    messages = quality.check_gold(events, drugs, reactions, saved, start, end, min_reports)
    raise_if_failed(messages)
    print("quality: all checks passed")
