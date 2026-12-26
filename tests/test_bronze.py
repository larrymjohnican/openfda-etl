"""Bronze helpers: lineage columns, the per-file replace condition, schema hints."""
from pathlib import Path

from pyspark.errors import PySparkException
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, StructType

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


def _hint_schema():
    return StructType.fromDDL(bronze.SCHEMA_HINTS)


def test_schema_hints_parse_as_a_table_schema(spark):
    # Auto Loader parses the hints as the column list of a CREATE TABLE ("name TYPE, ...").
    # StructType.fromDDL is more forgiving (it accepts "name: TYPE" at the top level), so
    # this uses Spark's strict table-schema parser, the one Auto Loader's error came from.
    parser = spark._jsparkSession.sessionState().sqlParser()

    parsed = parser.parseTableSchema(bronze.SCHEMA_HINTS)

    assert parsed.fieldNames()[0] == "safetyreportid"
    assert "patient" in list(parsed.fieldNames())


def test_schema_hints_pin_patient_as_a_struct_of_arrays():
    # Auto Loader with inferColumnTypes off reads a nested object as one JSON string, so
    # silver would have nothing to explode. Pinning patient as a struct is what gives
    # silver patient.drug and patient.reaction as arrays of structs.
    patient = _hint_schema()["patient"].dataType
    assert isinstance(patient["drug"].dataType, ArrayType)
    assert isinstance(patient["reaction"].dataType, ArrayType)
    drug = patient["drug"].dataType.elementType
    reaction = patient["reaction"].dataType.elementType
    for name in ["medicinalproduct", "drugcharacterization", "drugindication", "activesubstance"]:
        assert name in drug.fieldNames()
    for name in ["reactionmeddrapt", "reactionoutcome"]:
        assert name in reaction.fieldNames()
    assert "activesubstancename" in drug["activesubstance"].dataType.fieldNames()
    for name in ["patientonsetage", "patientsex"]:
        assert name in patient.fieldNames()


def test_schema_hints_name_every_field_of_the_sample_report(spark):
    # A field the hints do not name goes to _rescued_data. That is right for a field
    # openFDA adds later, but ordinary reports should leave _rescued_data empty.
    inferred = spark.read.json(str(FIXTURES / "api_sample_2026-09-26.jsonl")).schema
    pinned = _hint_schema()

    def names(schema, path):
        return set(_dig(schema, path).fieldNames())

    def _dig(schema, path):
        for step in path:
            schema = schema[step].dataType
            if isinstance(schema, ArrayType):
                schema = schema.elementType
        return schema

    for path in [["patient"], ["patient", "drug"], ["patient", "drug", "activesubstance"], ["patient", "reaction"]]:
        assert names(inferred, path) <= names(pinned, path), path


def test_schema_hints_read_the_same_drugs_and_reactions_as_plain_inference(spark):
    sample = str(FIXTURES / "api_sample_2026-09-26.jsonl")

    def children(df):
        drugs = df.select("safetyreportid", F.explode("patient.drug").alias("d")).select(
            "safetyreportid", "d.medicinalproduct", "d.activesubstance.activesubstancename"
        )
        reactions = df.select("safetyreportid", F.explode("patient.reaction").alias("r")).select(
            "safetyreportid", "r.reactionmeddrapt", "r.reactionoutcome"
        )
        return sorted(map(tuple, drugs.collect())), sorted(map(tuple, reactions.collect()))

    plain = children(spark.read.json(sample))
    pinned = children(spark.read.schema(_hint_schema()).json(sample))

    assert pinned == plain
    assert len(plain[0]) > 50  # the comparison is not an empty one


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
            raise PySparkException("[CONFIG_NOT_AVAILABLE] Not available.\n\tat java.lang.Thread.run")

    class RefusingSpark:
        conf = RefusingConf()

    assert bronze.limit_schema_sampling(RefusingSpark()) is False
    output = capsys.readouterr().out
    assert "default" in output
    assert "CONFIG_NOT_AVAILABLE" in output
    assert "java.lang" not in output  # one line, not the JVM stack trace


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
