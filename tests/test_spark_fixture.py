"""The shared local Spark session reads the API sample the way jobs will."""
from pathlib import Path

FIXTURE = Path(__file__).parent / "fixtures" / "api_sample_2026-09-26.jsonl"


def test_fixture_has_fifty_reports(spark):
    assert spark.read.json(str(FIXTURE)).count() == 50


def test_file_path_metadata_is_selectable(spark):
    df = spark.read.json(str(FIXTURE)).select("_metadata.file_path")
    paths = {row.file_path for row in df.collect()}
    assert len(paths) == 1
    assert next(iter(paths)).endswith("api_sample_2026-09-26.jsonl")


def test_session_settings(spark):
    assert spark.conf.get("spark.sql.session.timeZone") == "UTC"
    assert spark.conf.get("spark.sql.ansi.enabled") == "true"


def test_fixture_has_no_product_catalog_data(spark):
    reports = spark.read.json(str(FIXTURE))
    drug_fields = reports.select("patient.drug").schema["drug"].dataType.elementType.fieldNames()
    assert "openfda" not in drug_fields
