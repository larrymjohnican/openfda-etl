"""Silver transforms: pure PySpark, no Databricks and no table names.

Input is bronze-shaped: the report columns plus `_source_file` and `_ingested_at`.
Every function takes and returns DataFrames, so the same code runs in local tests
and on serverless. Serverless runs with ANSI mode on, where `to_date` and `cast`
throw on bad text, so unvalidated strings only go through `try_to_date` and
`try_cast`.
"""
from pyspark.sql import DataFrame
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
    # 20261340 or 20260231 without throwing under ANSI mode.
    is_real_date = received.rlike("^[0-9]{8}$") & F.try_to_date(received, "yyyyMMdd").isNotNull()
    return (
        F.when(F.col("safetyreportid").isNull() | (F.col("safetyreportid") == ""), F.lit(RULE_MISSING_ID))
        .when(~F.coalesce(is_real_date, F.lit(False)), F.lit(RULE_BAD_DATE))
    )


def _report_json(batch: DataFrame) -> F.Column:
    """The whole report as JSON text, without the lineage columns."""
    report_columns = [c for c in batch.columns if c not in _LINEAGE_COLUMNS]
    return F.to_json(F.struct(*report_columns))


def split_valid_rejected(batch: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Split a batch into valid reports and rejected reports.

    Rules run in the spec's order and the first failing rule wins. Valid rows keep
    every input column. Rejected rows carry the columns of `rejected_reports`.
    """
    ruled = batch.withColumn("_rule", _rule_failed(batch))

    valid = ruled.where(F.col("_rule").isNull()).drop("_rule")
    rejected = ruled.where(F.col("_rule").isNotNull()).select(
        "safetyreportid",
        F.col("receivedate").alias("receivedate_raw"),
        F.col("_rule").alias("rule"),
        "_source_file",
        "_ingested_at",
        _report_json(batch).alias("report_json"),
    )
    return valid, rejected
