"""Bronze helpers: lineage columns, the per-file replace condition, schema hints."""
import json
from pathlib import Path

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


def test_the_only_field_bronze_rescues_from_the_fixture_is_crewtestfield(spark):
    # Auto Loader rescues whatever the pinned schema does not name. So for each fixture
    # report, the keys the pinned schema lacks are exactly what _rescued_data will hold.
    # Not just "non-null": it must be crewtestfield, with the value the fixture carries.
    pinned_drug = _hint_schema()["patient"].dataType["drug"].dataType.elementType
    reports = [json.loads(line) for line in (FIXTURES / "bronze" / "extra_field.jsonl").read_text().splitlines()]

    rescued = []
    for report in reports:
        for drug in report["patient"]["drug"]:
            for key in set(drug) - set(pinned_drug.fieldNames()):
                rescued.append((report["safetyreportid"], key, drug[key]))

    assert rescued == [
        ("99900001", "crewtestfield", "unknown to openFDA"),
        ("99900002", "crewtestfield", "also unknown"),
    ]

    # The same reports stay usable by silver: known drug fields still read through the
    # pinned schema, next to the field that will be rescued.
    read = spark.read.schema(_hint_schema()).json(str(FIXTURES / "bronze" / "extra_field.jsonl"))
    drugs = read.select(F.explode("patient.drug").alias("d")).select(
        "d.medicinalproduct", "d.activesubstance.activesubstancename", "d.drugcharacterization"
    )
    assert sorted(map(tuple, drugs.collect())) == [
        ("CREWTESTDRUG A", "CREWTESTDRUG A", "1"),
        ("CREWTESTDRUG B", "CREWTESTDRUG B", "2"),
        ("CREWTESTDRUG C", "CREWTESTDRUG C", "1"),
    ]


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


class RecordingWrite:
    """Stands in for DataFrame.write: remembers how it was called. Local Spark has no
    Delta, and replaceWhere only exists there, so the write itself cannot run here."""

    def __init__(self):
        self.calls = []

    def format(self, name):
        self.calls.append(("format", name))
        return self

    def mode(self, name):
        self.calls.append(("mode", name))
        return self

    def option(self, key, value):
        self.calls.append(("option", key, value))
        return self

    def saveAsTable(self, table):
        self.calls.append(("saveAsTable", table))


class BatchWithRecordedWrite:
    """A real Spark DataFrame whose select/distinct/collect run for real; only .write is recorded."""

    def __init__(self, df):
        self.df = df
        self.write = RecordingWrite()

    def select(self, *args):
        return self.df.select(*args)


def test_batch_writer_replaces_exactly_the_files_in_the_batch(spark):
    # Two files in one batch, one of them with two rows. The writer must replace the rows
    # of those two files and nothing else, so another file's rows are never deleted.
    rows = [("/v/api/b.jsonl.gz", 1), ("/v/api/a.jsonl.gz", 2), ("/v/api/b.jsonl.gz", 3)]
    batch = BatchWithRecordedWrite(spark.createDataFrame(rows, "_source_file string, n int"))
    names = Names("workspace", "crew_t3_")

    bronze.make_batch_writer(names)(batch, 7)

    assert batch.write.calls == [
        ("format", "delta"),
        ("mode", "overwrite"),
        ("option", "replaceWhere", "_source_file IN ('/v/api/a.jsonl.gz', '/v/api/b.jsonl.gz')"),
        ("saveAsTable", "workspace.crew_t3_bronze.drug_events"),
    ]


def test_empty_batch_writes_nothing(spark):
    # An empty micro-batch has no files, and "IN ()" is not valid SQL, so it is skipped.
    # The names point nowhere: a write would fail, so reaching the end proves no write.
    write = bronze.make_batch_writer(Names("workspace", "crew_none_"))
    empty = spark.createDataFrame([], "_source_file string")

    write(empty, 0)
