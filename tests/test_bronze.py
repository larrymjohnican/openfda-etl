"""Bronze helpers: lineage columns, the per-file replace condition, schema hints."""
from pathlib import Path

from pyspark.errors import PySparkException

from lakehouse import bronze
from lakehouse.config import Names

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


def test_extra_field_fixture_has_two_reports_with_an_unknown_drug_field(spark):
    # The live check lands this file after the sample to prove an unknown nested field is
    # kept in _rescued_data. So every report must carry the field, and the sample must not.
    extra = spark.read.json(str(FIXTURES / "bronze" / "extra_field.jsonl"))
    sample = spark.read.json(str(FIXTURES / "api_sample_2026-09-26.jsonl"))

    assert extra.count() == 2
    assert extra.where("patient.drug[0].crewtestfield IS NULL").count() == 0
    assert "crewtestfield" not in sample.schema.simpleString()
    assert extra.select("safetyreportid", "receivedate", "patient.reaction").count() == 2


def test_schema_sampling_limit_refused_by_serverless_does_not_fail_bronze(capsys):
    # Serverless answers CONFIG_NOT_AVAILABLE for this setting. Bronze must go on with
    # Auto Loader's default sample and say so, not fail the task.
    class RefusingConf:
        def set(self, key, value):
            raise PySparkException("[CONFIG_NOT_AVAILABLE] Configuration is not available.")

    class RefusingSpark:
        conf = RefusingConf()

    assert bronze.limit_schema_sampling(RefusingSpark()) is False
    assert "default" in capsys.readouterr().out


def test_nothing_landed_returns_without_starting_a_stream(capsys):
    # The /Volumes path does not exist on this machine, so nothing has "landed".
    # spark=None proves the function never touches Spark in that case.
    names = Names("workspace", "crew_none_")

    bronze.run_bronze(None, names)

    assert "nothing landed yet" in capsys.readouterr().out


def test_has_landed_files_finds_gzip_files_in_subfolders(tmp_path):
    assert not bronze.has_landed_files(str(tmp_path))
    (tmp_path / "api").mkdir()
    (tmp_path / "api" / "notes.txt").write_text("not a data file")
    assert not bronze.has_landed_files(str(tmp_path))
    (tmp_path / "api" / "2026-09-26.jsonl.gz").write_bytes(b"")
    assert bronze.has_landed_files(str(tmp_path))


def test_reader_options_match_the_design():
    names = Names("workspace", "crew_t3_")

    options = bronze.reader_options(names)

    assert options["cloudFiles.format"] == "json"
    assert options["pathGlobFilter"] == "*.jsonl.gz"
    assert options["cloudFiles.inferColumnTypes"] == "false"
    assert options["cloudFiles.schemaEvolutionMode"] == "rescue"
    assert options["cloudFiles.allowOverwrites"] == "true"
    assert options["cloudFiles.schemaHints"] == bronze.SCHEMA_HINTS
    assert options["cloudFiles.schemaLocation"].startswith(names.checkpoints_dir)


def test_schema_inference_samples_at_most_five_files(spark):
    # Auto Loader reads this limit from a Spark setting, not from a reader option
    # (as an option it is rejected: CF_UNKNOWN_OPTION_KEYS_ERROR).
    bronze.limit_schema_sampling(spark)

    assert spark.conf.get("spark.databricks.cloudFiles.schemaInference.sampleSize.numFiles") == "5"


def test_empty_batch_writes_nothing(spark):
    # An empty micro-batch has no files, and "IN ()" is not valid SQL, so it is skipped.
    # The names point nowhere: a write would fail, so reaching the end proves no write.
    write = bronze.make_batch_writer(Names("workspace", "crew_none_"))
    empty = spark.createDataFrame([], "_source_file string")

    write(empty, 0)
