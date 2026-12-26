"""Bronze helpers: lineage columns, the per-file replace condition, schema hints."""
from pathlib import Path

from lakehouse import bronze

FIXTURES = Path(__file__).parent / "fixtures"


def test_add_lineage_columns(spark):
    df = spark.read.json(str(FIXTURES / "api_sample_2026-09-26.jsonl"))

    rows = bronze.add_lineage(df).select("_source_file", "_ingested_at").collect()

    assert len(rows) == 50
    assert all(row["_source_file"].endswith("api_sample_2026-09-26.jsonl") for row in rows)
    assert all(row["_ingested_at"] is not None for row in rows)


def test_replace_condition_quotes():
    condition = bronze.replace_condition(["/a/x.gz", "/a/o'b.gz"])

    assert condition == "_source_file IN ('/a/x.gz', '/a/o''b.gz')"


def test_schema_hints_cover_silver_fields():
    for field in [
        "safetyreportid",
        "receivedate",
        "receiptdate",
        "safetyreportversion",
        "serious",
        "seriousnessdeath",
        "seriousnesshospitalization",
        "primarysourcecountry",
        "patient",
    ]:
        assert field in bronze.SCHEMA_HINTS
