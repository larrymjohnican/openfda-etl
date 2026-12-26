"""Silver transforms: bronze-shaped reports in, clean tables and rejects out.

The edge-case file has one report per case. Two source files are simulated by
giving reports whose companynumb starts with "B-" a later file and ingest time.
"""
import json
from collections import Counter
from datetime import datetime
from pathlib import Path

from pyspark.sql import functions as F

from lakehouse.silver import (
    RULE_BAD_DATE,
    RULE_DUPLICATE,
    RULE_MISSING_ID,
    latest_per_report,
    load_fda_codes,
    split_valid_rejected,
    to_adverse_events,
    to_event_drugs,
    to_event_reactions,
)
from pipeline.validate import extract_drugs, extract_reactions, validate_reports

FIXTURES = Path(__file__).parent / "fixtures"
EDGE_CASES = FIXTURES / "silver" / "edge_cases.jsonl"
API_SAMPLE = FIXTURES / "api_sample_2026-09-26.jsonl"
FDA_CODES = Path(__file__).parent.parent / "lakehouse" / "seeds" / "fda_codes.csv"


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
        # Python dates start at year 1, so the SQL Server path rejects year 0000.
        "bad-year-zero": "00000101",
    }


def test_year_zero_receivedate_is_rejected_exactly_once_and_never_valid(spark):
    valid, rejected = split_valid_rejected(edge_case_bronze(spark))

    assert [r.rule for r in rejected.where(F.col("safetyreportid") == "bad-year-zero").collect()] == [RULE_BAD_DATE]
    assert valid.where(F.col("safetyreportid") == "bad-year-zero").count() == 0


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


def sample_bronze(spark):
    """The 50-report API sample with the lineage columns bronze would add."""
    return (
        spark.read.json(str(API_SAMPLE))
        .withColumn("_source_file", F.lit("api_sample_2026-09-26.jsonl"))
        .withColumn("_ingested_at", F.lit("2026-12-01 00:00:00").cast("timestamp"))
    )


def test_silver_matches_sql_server_extraction(spark):
    """Silver must give the same rows the SQL Server path gets from the same reports."""
    reports = [json.loads(line) for line in API_SAMPLE.read_text().splitlines()]
    expected_reports = validate_reports(reports)
    expected_drugs = Counter(
        (d["safetyreportid"], d["medicinalproduct"], d["activesubstancename"],
         d["drugcharacterization"], d["drugindication"])
        for report in expected_reports
        for d in extract_drugs(report)
    )
    expected_reactions = Counter(
        (r["safetyreportid"], r["reactionmeddrapt"], r["reactionoutcome"])
        for report in expected_reports
        for r in extract_reactions(report)
    )

    valid, rejected = split_valid_rejected(sample_bronze(spark))
    winners = latest_per_report(valid)

    assert rejected.count() == len(reports) - len(expected_reports)
    assert {r.safetyreportid for r in to_adverse_events(winners).collect()} == {
        r["safetyreportid"] for r in expected_reports
    }
    assert Counter(
        (r.safetyreportid, r.medicinalproduct, r.activesubstancename,
         r.drugcharacterization, r.drugindication)
        for r in to_event_drugs(winners).collect()
    ) == expected_drugs
    assert Counter(
        (r.safetyreportid, r.reactionmeddrapt, r.reactionoutcome)
        for r in to_event_reactions(winners).collect()
    ) == expected_reactions
    # The sample is non-trivial, so an empty-equals-empty pass can't happen.
    assert sum(expected_drugs.values()) > 50
    assert sum(expected_reactions.values()) > 50


def edge_case_winners(spark):
    valid, _ = split_valid_rejected(edge_case_bronze(spark))
    return latest_per_report(valid)


def test_report_without_patient_has_no_children(spark):
    """No patient, patient.drug null and patient.drug [] must give zero children and no error."""
    winners = edge_case_winners(spark).where(F.col("safetyreportid").isin("no-patient", "drug-null", "drug-empty"))

    assert winners.count() == 3
    assert to_adverse_events(winners).count() == 3
    assert to_event_drugs(winners).count() == 0
    assert to_event_reactions(winners).count() == 0


def test_child_seq_and_missing_activesubstance(spark):
    winners = edge_case_winners(spark).where(F.col("safetyreportid") == "two-drugs")

    drugs = sorted(to_event_drugs(winners).collect(), key=lambda r: r.drug_seq)
    assert [(r.drug_seq, r.medicinalproduct, r.activesubstancename) for r in drugs] == [
        (0, "ASPIRIN", "ASPIRIN"),
        (1, "MYSTERY PILL", None),
    ]
    assert [(r.drugcharacterization, r.drugindication) for r in drugs] == [("1", "PAIN"), ("2", None)]

    reactions = sorted(to_event_reactions(winners).collect(), key=lambda r: r.reaction_seq)
    assert [(r.reaction_seq, r.reactionmeddrapt, r.reactionoutcome) for r in reactions] == [
        (0, "Nausea", "1"),
        (1, "Headache", "6"),
    ]


def test_adverse_events_has_the_spec_columns(spark):
    winners = edge_case_winners(spark).where(F.col("safetyreportid") == "two-drugs")
    events = to_adverse_events(winners)

    assert events.columns == [
        "safetyreportid", "receivedate", "serious", "seriousnessdeath",
        "seriousnesshospitalization", "primarysourcecountry", "patientonsetage",
        "patientsex", "_source_file", "_ingested_at",
    ]
    assert dict(events.dtypes)["receivedate"] == "date"
    row = events.collect()[0]
    assert (row.receivedate.isoformat(), row.patientonsetage, row.patientsex) == ("2026-09-26", "57", "1")
    assert (row.serious, row.seriousnessdeath, row.seriousnesshospitalization) == ("1", "2", "1")
    assert row.primarysourcecountry == "US"


def test_child_tables_have_the_spec_columns(spark):
    winners = edge_case_winners(spark)
    assert to_event_drugs(winners).columns == [
        "safetyreportid", "drug_seq", "medicinalproduct", "activesubstancename",
        "drugcharacterization", "drugindication",
    ]
    assert to_event_reactions(winners).columns == [
        "safetyreportid", "reaction_seq", "reactionmeddrapt", "reactionoutcome",
    ]


def test_fda_codes_seed(spark):
    codes = load_fda_codes(spark, str(FDA_CODES))

    assert codes.columns == ["field", "code", "label"]
    assert all(t == "string" for _, t in codes.dtypes)
    rows = codes.collect()
    assert len(rows) == 16  # 3 patientsex + 2 serious + 1 + 1 + 3 drugcharacterization + 6 reactionoutcome
    assert len({(r.field, r.code) for r in rows}) == 16
    assert Counter(r.field for r in rows) == {
        "patientsex": 3,
        "serious": 2,
        "seriousnessdeath": 1,
        "seriousnesshospitalization": 1,
        "drugcharacterization": 3,
        "reactionoutcome": 6,
    }
    assert {r.label for r in rows if r.field == "patientsex" and r.code == "0"} == {"Unknown"}


# Ordering tests. Each builds copies of ONE report (id "r1") that differ only in
# the fields under test, so removing a sort key from the code changes the winner.
# Row: (label, source_file, ingested_at, receiptdate, version)
EARLY = datetime(2026, 12, 1)
LATE = datetime(2026, 12, 2)


def copies_of_one_report(spark, rows):
    return spark.createDataFrame(
        [("r1", "20260926", label, receiptdate, version, source_file, ingested_at)
         for label, source_file, ingested_at, receiptdate, version in rows],
        "safetyreportid string, receivedate string, label string, receiptdate string, "
        "safetyreportversion string, _source_file string, _ingested_at timestamp",
    )


def winner_label(spark, rows):
    valid, _ = split_valid_rejected(copies_of_one_report(spark, rows))
    return [r.label for r in latest_per_report(valid).collect()]


def test_newer_ingest_beats_later_receiptdate_higher_version_and_later_filename(spark):
    rows = [
        ("older-but-looks-newer", "z_old.jsonl", EARLY, "20261201", "9"),
        ("newer-ingest", "a_new.jsonl", LATE, "20260926", "1"),
    ]
    assert winner_label(spark, rows) == ["newer-ingest"]


def test_tied_ingest_receiptdate_beats_higher_version_and_later_filename(spark):
    rows = [
        ("later-receiptdate", "a.jsonl", EARLY, "20261001", "1"),
        ("higher-version", "z.jsonl", EARLY, "20260926", "5"),
    ]
    assert winner_label(spark, rows) == ["later-receiptdate"]


def test_tied_ingest_and_receiptdate_compare_versions_as_numbers(spark):
    # As text "2" sorts after "10", and the later filename also favors "2".
    rows = [
        ("version-10", "a.jsonl", EARLY, "20260926", "10"),
        ("version-2", "z.jsonl", EARLY, "20260926", "2"),
    ]
    assert winner_label(spark, rows) == ["version-10"]


def test_tied_on_everything_but_filename_later_filename_wins(spark):
    rows = [
        ("file-a", "a.jsonl", EARLY, "20260926", "1"),
        ("file-b", "b.jsonl", EARLY, "20260926", "1"),
    ]
    assert winner_label(spark, rows) == ["file-b"]


def test_same_file_duplicates_compare_versions_as_numbers(spark):
    rows = [
        ("version-2", "a.jsonl", EARLY, "20260926", "2"),
        ("version-10", "a.jsonl", EARLY, "20260926", "10"),
    ]
    valid, rejected = split_valid_rejected(copies_of_one_report(spark, rows))
    assert [r.label for r in valid.collect()] == ["version-10"]
    assert [r.rule for r in rejected.collect()] == [RULE_DUPLICATE]


def test_same_file_duplicates_receiptdate_beats_higher_version(spark):
    rows = [
        ("higher-version", "a.jsonl", EARLY, "20260926", "9"),
        ("later-receiptdate", "a.jsonl", EARLY, "20261001", "1"),
    ]
    valid, _ = split_valid_rejected(copies_of_one_report(spark, rows))
    assert [r.label for r in valid.collect()] == ["later-receiptdate"]
