"""Silver transforms: pure PySpark, no Databricks and no table names.

Input is bronze-shaped: the report columns plus `_source_file` and `_ingested_at`.
Every function takes and returns DataFrames, so the same code runs in local tests
and on serverless. Serverless runs with ANSI mode on, where `to_date` and `cast`
throw on bad text, so unvalidated strings only go through `try_to_date` and
`try_cast`.
"""
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

RULE_MISSING_ID = "missing_safetyreportid"
RULE_BAD_DATE = "bad_receivedate"
RULE_DUPLICATE = "duplicate_safetyreportid"

# Columns bronze adds around the report. They are not part of the report itself.
_LINEAGE_COLUMNS = ["_source_file", "_ingested_at", "_rescued_data"]


def _rule_failed(batch: DataFrame) -> F.Column:
    """The name of the first rule a row fails, or null if it passes rules 1 and 2.

    `when` chains stop at the first match, which gives "first failing rule wins":
    a report with no id and a bad date is reported as missing its id only.
    """
    received = F.col("receivedate")
    # The regex rejects full-width digits and short strings that Spark's date
    # parser might accept; try_to_date then rejects impossible dates such as
    # 20261340 or 20260231 without throwing under ANSI mode. Spark accepts year
    # 0000 but Python dates start at year 1, so validate.py rejects it; so do we.
    is_real_date = (
        received.rlike("^[0-9]{8}$")
        & ~received.startswith("0000")
        & F.try_to_date(received, "yyyyMMdd").isNotNull()
    )
    return (
        F.when(F.col("safetyreportid").isNull() | (F.col("safetyreportid") == ""), F.lit(RULE_MISSING_ID))
        .when(~F.coalesce(is_real_date, F.lit(False)), F.lit(RULE_BAD_DATE))
    )


def _report_json(batch: DataFrame) -> F.Column:
    """The whole report as JSON text, without the lineage columns."""
    report_columns = [c for c in batch.columns if c not in _LINEAGE_COLUMNS]
    return F.to_json(F.struct(*report_columns))


def _newest_first() -> list[F.Column]:
    """Sort keys that put the newest version of a report first.

    The version is cast with try_cast so a non-numeric version sorts last
    instead of failing the whole batch under ANSI mode.
    """
    return [
        F.col("receiptdate").desc_nulls_last(),
        F.col("safetyreportversion").try_cast("int").desc_nulls_last(),
    ]


def _as_rejected(rows: DataFrame, rule: F.Column, report_json: F.Column) -> DataFrame:
    """Shape rows as `rejected_reports`, labelled with the rule that rejected them."""
    return rows.select(
        "safetyreportid",
        F.col("receivedate").alias("receivedate_raw"),
        rule.alias("rule"),
        "_source_file",
        "_ingested_at",
        report_json.alias("report_json"),
    )


def split_valid_rejected(batch: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Split a batch into valid reports and rejected reports.

    Rules run in the spec's order and the first failing rule wins. Valid rows keep
    every input column. Rejected rows carry the columns of `rejected_reports`.

    Duplicates are ranked only among rows that passed rules 1 and 2, so a copy
    with a bad date can never push out a good copy of the same report.
    """
    report_json = _report_json(batch)
    ruled = batch.withColumn("_rule", _rule_failed(batch))

    failed = _as_rejected(ruled.where(F.col("_rule").isNotNull()), F.col("_rule"), report_json)

    # Rank within (file, id): rank 1 is kept. The last sort key is a hash of the
    # whole report, so two identical-looking rows still get a fixed order.
    same_report_in_file = Window.partitionBy("_source_file", "safetyreportid").orderBy(
        *_newest_first(), F.sha2(report_json, 256).desc()
    )
    ranked = ruled.where(F.col("_rule").isNull()).withColumn("_rank", F.row_number().over(same_report_in_file))

    valid = ranked.where(F.col("_rank") == 1).drop("_rule", "_rank")
    duplicates = _as_rejected(ranked.where(F.col("_rank") > 1), F.lit(RULE_DUPLICATE), report_json)
    return valid, failed.unionByName(duplicates)


def latest_per_report(valid: DataFrame) -> DataFrame:
    """One row per safetyreportid: the copy that should be in silver.

    The same id in different files is an update, not a rejection. The newest
    `_ingested_at` wins; ties fall back to the newest report data, then to the
    file name so the answer never depends on row order.
    """
    newest_first = Window.partitionBy("safetyreportid").orderBy(
        F.col("_ingested_at").desc(), *_newest_first(), F.col("_source_file").desc()
    )
    return (
        valid.withColumn("_rank", F.row_number().over(newest_first))
        .where(F.col("_rank") == 1)
        .drop("_rank")
    )


def to_adverse_events(reports: DataFrame) -> DataFrame:
    """The `adverse_events` table: one row per report, codes kept as raw strings.

    Reports reaching this point passed the date rule, but try_to_date keeps the
    function safe if it is ever called on something else.
    """
    return reports.select(
        "safetyreportid",
        F.try_to_date(F.col("receivedate"), "yyyyMMdd").alias("receivedate"),
        "serious",
        "seriousnessdeath",
        "seriousnesshospitalization",
        "primarysourcecountry",
        F.col("patient.patientonsetage").alias("patientonsetage"),
        F.col("patient.patientsex").alias("patientsex"),
        "_source_file",
        "_ingested_at",
    )


def to_event_drugs(reports: DataFrame) -> DataFrame:
    """The `event_drugs` table: one row per entry of patient.drug.

    posexplode numbers the entries from 0 and drops reports whose patient or
    drug list is null or empty, so those reports simply have no drug rows.
    """
    drugs = reports.select("safetyreportid", F.posexplode(F.col("patient.drug")).alias("drug_seq", "drug"))
    return drugs.select(
        "safetyreportid",
        "drug_seq",
        F.col("drug.medicinalproduct").alias("medicinalproduct"),
        F.col("drug.activesubstance.activesubstancename").alias("activesubstancename"),
        F.col("drug.drugcharacterization").alias("drugcharacterization"),
        F.col("drug.drugindication").alias("drugindication"),
    )


def load_fda_codes(spark: SparkSession, path: str) -> DataFrame:
    """Read the code labels seed (`field, code, label`) with every column as a string.

    Codes such as '0' and '1' must stay text, as they are in the reports, so
    schema inference is left off.
    """
    return spark.read.option("header", True).option("inferSchema", False).csv(path)


def to_event_reactions(reports: DataFrame) -> DataFrame:
    """The `event_reactions` table: one row per entry of patient.reaction."""
    reactions = reports.select(
        "safetyreportid", F.posexplode(F.col("patient.reaction")).alias("reaction_seq", "reaction")
    )
    return reactions.select(
        "safetyreportid",
        "reaction_seq",
        F.col("reaction.reactionmeddrapt").alias("reactionmeddrapt"),
        F.col("reaction.reactionoutcome").alias("reactionoutcome"),
    )
