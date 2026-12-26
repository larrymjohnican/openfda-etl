"""Silver writer: apply the silver transforms to new bronze rows and write the tables.

The transforms live in lakehouse/silver.py and are tested locally. This module does the
Delta writes (DELETE, MERGE, INSERT OVERWRITE), which only run on Databricks. Every piece
of SQL text comes from a small function that returns a string, so each can be read and
tested on its own.

One run does four steps in this order (spec 6.5):
  1. replace the rejected_reports rows of the batch's source files;
  2. replace the child rows (drugs, reactions) of every winning report;
  3. MERGE the winning reports into adverse_events;
  4. move load_progress forward, last.
Each step is safe to repeat, and step 4 comes last, so a failure anywhere just means the
next run does the same batch again.
"""
import csv
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from lakehouse import silver
from lakehouse.config import Names

SEED_PATH = Path(__file__).parent / "seeds" / "fda_codes.csv"

# Progress is passed around as text in this format, so it never goes through a Python
# datetime (whose time zone handling differs between a laptop and serverless).
TS_FORMAT = "yyyy-MM-dd HH:mm:ss.SSSSSS"

BATCH_VIEW = "silver_batch"
WINNERS_VIEW = "silver_winners"


# ---- SQL text ------------------------------------------------------------------


def read_progress_sql(names: Names) -> str:
    """SQL that returns load_progress as text, or NULL when silver has processed nothing."""
    table = names.table("silver", "load_progress")
    return f"SELECT date_format(max(last_ingested_at), '{TS_FORMAT}') FROM {table}"


def latest_ingest_sql(names: Names, old_progress: str | None) -> str:
    """SQL that returns the newest _ingested_at in bronze after old_progress, as text.

    NULL when bronze has nothing newer, which means there is no batch.
    """
    bronze = names.table("bronze", "drug_events")
    where = f"WHERE _ingested_at > TIMESTAMP '{old_progress}'" if old_progress else ""
    return f"SELECT date_format(max(_ingested_at), '{TS_FORMAT}') FROM {bronze} {where}".rstrip()


def new_rows_sql(names: Names, old_progress: str | None, new_progress: str) -> str:
    """SQL for the batch: bronze rows after old_progress, up to and including new_progress.

    The upper bound fixes the batch. Rows bronze gets while silver runs wait for the
    next run instead of being skipped when progress moves.
    """
    bronze = names.table("bronze", "drug_events")
    conditions = [f"_ingested_at <= TIMESTAMP '{new_progress}'"]
    if old_progress:
        conditions.insert(0, f"_ingested_at > TIMESTAMP '{old_progress}'")
    return f"SELECT * FROM {bronze} WHERE " + " AND ".join(conditions)


def delete_rejected_sql(rejected_table: str, batch_view: str) -> str:
    """Step 1, delete half: remove the rejects of every file in the batch.

    A file that is read again replaces its own rejects, so a rerun never doubles them.
    """
    return f"DELETE FROM {rejected_table} WHERE _source_file IN (SELECT DISTINCT _source_file FROM {batch_view})"


def delete_children_sql(child_table: str, winners_view: str) -> str:
    """Step 2, delete half: remove the child rows of every winning report.

    The new child rows are inserted right after, so each report ends up with exactly
    the rows of its winning version, even when a newer version has fewer drugs.
    """
    return f"DELETE FROM {child_table} WHERE safetyreportid IN (SELECT safetyreportid FROM {winners_view})"


def merge_adverse_events_sql(events_table: str, winners_view: str) -> str:
    """Step 3: update a report that is already in silver, insert one that is not."""
    return (
        f"MERGE INTO {events_table} AS target USING {winners_view} AS source "
        "ON target.safetyreportid = source.safetyreportid "
        "WHEN MATCHED THEN UPDATE SET * "
        "WHEN NOT MATCHED THEN INSERT *"
    )


def advance_progress_sql(names: Names, new_progress: str) -> str:
    """Step 4: the one row of load_progress becomes new_progress, in one atomic statement."""
    table = names.table("silver", "load_progress")
    return f"INSERT OVERWRITE {table} SELECT TIMESTAMP '{new_progress}'"


# ---- the writes ----------------------------------------------------------------


def fda_codes_frame(spark: SparkSession, path: Path) -> DataFrame:
    """The code labels as a DataFrame, read with Python's csv module.

    Reading the seed in Python instead of spark.read.csv means the same code works on
    serverless, where a path inside the bundle is not guaranteed to be readable by Spark.
    The file is about 15 lines.
    """
    with open(path, newline="") as seed:
        rows = [(row["field"], row["code"], row["label"]) for row in csv.DictReader(seed)]
    return spark.createDataFrame(rows, "field string, code string, label string")


def reload_fda_codes(spark: SparkSession, names: Names) -> None:
    """Replace fda_codes with the seed file, in full, every run."""
    codes = fda_codes_frame(spark, SEED_PATH)
    codes.write.mode("overwrite").saveAsTable(names.table("silver", "fda_codes"))


def read_batch(spark: SparkSession, names: Names):
    """The new bronze rows and the progress value they reach, or None when nothing is new.

    Also None when bronze does not exist yet: nothing has ever landed.
    """
    if not spark.catalog.tableExists(names.table("bronze", "drug_events")):
        return None
    old_progress = spark.sql(read_progress_sql(names)).first()[0]
    new_progress = spark.sql(latest_ingest_sql(names, old_progress)).first()[0]
    if new_progress is None:
        return None
    return spark.sql(new_rows_sql(names, old_progress, new_progress)), new_progress


def replace_rejected(spark: SparkSession, names: Names, batch: DataFrame, rejected: DataFrame) -> None:
    """Step 1: delete the batch files' old rejects, then insert the new ones."""
    table = names.table("silver", "rejected_reports")
    batch.createOrReplaceTempView(BATCH_VIEW)
    spark.sql(delete_rejected_sql(table, BATCH_VIEW))
    rejected.write.mode("append").saveAsTable(table)


def replace_children(spark: SparkSession, names: Names, winners: DataFrame) -> None:
    """Step 2: delete the winning reports' old drugs and reactions, then insert the new ones."""
    winners.select("safetyreportid").createOrReplaceTempView(WINNERS_VIEW)
    children = [
        ("event_drugs", silver.to_event_drugs(winners)),
        ("event_reactions", silver.to_event_reactions(winners)),
    ]
    for name, rows in children:
        table = names.table("silver", name)
        spark.sql(delete_children_sql(table, WINNERS_VIEW))
        rows.write.mode("append").saveAsTable(table)


def merge_reports(spark: SparkSession, names: Names, winners: DataFrame) -> None:
    """Step 3: MERGE the winning reports into adverse_events."""
    silver.to_adverse_events(winners).createOrReplaceTempView(WINNERS_VIEW)
    spark.sql(merge_adverse_events_sql(names.table("silver", "adverse_events"), WINNERS_VIEW))


def advance_progress(spark: SparkSession, names: Names, new_progress: str) -> None:
    """Step 4: record that everything up to new_progress is done."""
    spark.sql(advance_progress_sql(names, new_progress))


def run_silver(spark: SparkSession, names: Names) -> dict:
    """Load the new bronze rows into silver; return counts for the job log.

    Returns bronze_rows (rows in the batch), valid and rejected (rows that passed or
    failed the rules; they add up to bronze_rows) and reports_merged (distinct reports
    written to adverse_events).
    """
    reload_fda_codes(spark, names)
    found = read_batch(spark, names)
    if found is None:
        print("silver: no new bronze rows, nothing to do")
        return {"bronze_rows": 0, "valid": 0, "rejected": 0, "reports_merged": 0}
    batch, new_progress = found

    valid, rejected = silver.split_valid_rejected(batch)
    winners = silver.latest_per_report(valid)
    bronze_rows = batch.count()
    rejected_rows = rejected.count()
    reports_merged = winners.count()

    replace_rejected(spark, names, batch, rejected)
    replace_children(spark, names, winners)
    merge_reports(spark, names, winners)
    advance_progress(spark, names, new_progress)

    counts = {
        "bronze_rows": bronze_rows,
        "valid": bronze_rows - rejected_rows,
        "rejected": rejected_rows,
        "reports_merged": reports_merged,
    }
    print(f"silver: {counts}")
    return counts
