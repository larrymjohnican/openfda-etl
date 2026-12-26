"""Gold transforms: pure PySpark functions from silver DataFrames to gold DataFrames.

Nothing here reads or writes a table. The writers (Task 6) pass silver in and save
what comes back, so every rule in this file can be tested on a laptop.

Gold counts only reports whose receivedate is inside the coverage window, both
ends included (spec 6.6).
"""
from datetime import date, timedelta

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

WEEKLY_SCHEMA = (
    "week_start date, quarter string, first_date date, last_date date, "
    "days_covered int, is_full_week boolean"
)


def quarter_label(day: date) -> str:
    """Quarter name such as 2026-Q3."""
    return f"{day.year}-Q{(day.month - 1) // 3 + 1}"


def weekly_buckets(start: date, end: date) -> list[dict]:
    """One bucket per (Monday week, quarter) of the calendar from start to end.

    Built from the calendar, not from the data, so a week with no reports still
    has a bucket. A week that crosses a quarter boundary is split in two, so the
    weeks add up exactly to the quarters.
    """
    buckets: dict[tuple, dict] = {}
    day = start
    while day <= end:
        week_start = day - timedelta(days=day.weekday())
        key = (week_start, quarter_label(day))
        if key not in buckets:
            buckets[key] = {
                "week_start": week_start,
                "quarter": key[1],
                "first_date": day,
                "last_date": day,
                "days_covered": 0,
            }
        buckets[key]["last_date"] = day
        buckets[key]["days_covered"] += 1
        day += timedelta(days=1)
    result = list(buckets.values())
    for bucket in result:
        bucket["is_full_week"] = bucket["days_covered"] == 7
    return result


def events_in_window(events: DataFrame, start: date, end: date) -> DataFrame:
    """Reports received from start to end, both days included."""
    return events.where((F.col("receivedate") >= F.lit(start)) & (F.col("receivedate") <= F.lit(end)))


def weekly_trends(events: DataFrame, start: date, end: date) -> DataFrame:
    """Reports and serious reports per calendar bucket of the window.

    Starts from the calendar buckets and left joins the counts, so weeks with
    no reports keep a row (reports 0, serious_share NULL).
    """
    spark = events.sparkSession
    rows = [
        (b["week_start"], b["quarter"], b["first_date"], b["last_date"], b["days_covered"], b["is_full_week"])
        for b in weekly_buckets(start, end)
    ]
    buckets = spark.createDataFrame(rows, WEEKLY_SCHEMA)

    # date_trunc("week") gives the Monday of the week as a timestamp.
    counts = (
        events_in_window(events, start, end)
        .withColumn("week_start", F.date_trunc("week", F.col("receivedate")).cast("date"))
        .withColumn(
            "quarter",
            F.concat(F.year("receivedate").cast("string"), F.lit("-Q"), F.quarter("receivedate").cast("string")),
        )
        .groupBy("week_start", "quarter")
        .agg(
            F.countDistinct("safetyreportid").alias("reports"),
            F.countDistinct(F.when(F.col("serious") == "1", F.col("safetyreportid"))).alias("serious_reports"),
        )
    )
    joined = buckets.join(counts, ["week_start", "quarter"], "left")
    reports = F.coalesce(F.col("reports"), F.lit(0))
    serious = F.coalesce(F.col("serious_reports"), F.lit(0))
    return joined.select(
        "week_start",
        "quarter",
        "first_date",
        "last_date",
        "days_covered",
        "is_full_week",
        reports.cast("long").alias("reports"),
        serious.cast("long").alias("serious_reports"),
        # ANSI mode makes x / 0 an error, so only divide when there are reports.
        F.when(reports > 0, serious / reports).alias("serious_share"),
    )
