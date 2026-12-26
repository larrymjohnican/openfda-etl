"""Silver transforms: bronze-shaped reports in, clean tables and rejects out.

The edge-case file has one report per case. Two source files are simulated by
giving reports whose companynumb starts with "B-" a later file and ingest time.
"""
from pathlib import Path

from pyspark.sql import functions as F

from lakehouse.silver import (
    RULE_BAD_DATE,
    RULE_DUPLICATE,
    RULE_MISSING_ID,
    latest_per_report,
    split_valid_rejected,
)

FIXTURES = Path(__file__).parent / "fixtures"
EDGE_CASES = FIXTURES / "silver" / "edge_cases.jsonl"


def edge_case_bronze(spark):
    """Edge-case reports with the lineage columns bronze would add."""
    is_file_b = F.col("companynumb").startswith("B-")
    return (
        spark.read.json(str(EDGE_CASES))
        .withColumn("_source_file", F.when(is_file_b, "file_b.jsonl").otherwise("file_a.jsonl"))
        .withColumn(
            "_ingested_at",
            F.when(is_file_b, F.lit("2026-12-02 00:00:00")).otherwise(F.lit("2026-12-01 00:00:00")).cast("timestamp"),
        )
    )


def test_rules(spark):
    _, rejected = split_valid_rejected(edge_case_bronze(spark))
    rows = rejected.collect()

    missing = [r for r in rows if r.rule == RULE_MISSING_ID]
    # null id, empty id, and the report that has a missing id AND a bad date
    assert len(missing) == 3
    assert {r.safetyreportid for r in missing} == {None, ""}

    bad_date = {r.safetyreportid: r.receivedate_raw for r in rows if r.rule == RULE_BAD_DATE}
    assert bad_date == {
        "bad-month": "20261340",
        "bad-dashes": "2026-09-26",
        "bad-short": "2026092",
        "bad-letters": "abcdefgh",
        "bad-fullwidth": "２０２６０９２６",
        "bad-null": None,
        "bad-feb-31": "20260231",
    }


def test_missing_id_with_bad_date_is_reported_once_as_missing_id(spark):
    _, rejected = split_valid_rejected(edge_case_bronze(spark))
    row = rejected.where(F.col("receivedate_raw") == "abcdefgh").where(F.col("safetyreportid").isNull()).collect()
    assert [r.rule for r in row] == [RULE_MISSING_ID]


def test_duplicate_in_one_file_keeps_latest_receiptdate(spark):
    valid, rejected = split_valid_rejected(edge_case_bronze(spark))

    kept = valid.where(F.col("safetyreportid") == "dup-1").collect()
    assert [(r.companynumb, r.receiptdate) for r in kept] == [("dup-newer", "20261001")]

    dropped = rejected.where(F.col("safetyreportid") == "dup-1").collect()
    assert [r.rule for r in dropped] == [RULE_DUPLICATE]
    assert "dup-older" in dropped[0].report_json


def test_same_id_in_two_files_is_an_update(spark):
    bronze = edge_case_bronze(spark)
    valid, rejected = split_valid_rejected(bronze)

    # Both copies are valid: different files make it an update, not a duplicate.
    assert valid.where(F.col("safetyreportid") == "update-1").count() == 2
    assert rejected.where(F.col("safetyreportid") == "update-1").count() == 0

    winner = latest_per_report(valid).where(F.col("safetyreportid") == "update-1").collect()
    assert [(r._source_file, r.companynumb) for r in winner] == [("file_b.jsonl", "B-copy")]
