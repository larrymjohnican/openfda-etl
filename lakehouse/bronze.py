"""Bronze: load landed openFDA files into bronze.drug_events with Auto Loader.

Bronze keeps each report as openFDA sent it (every leaf value a string) and adds two
lineage columns. Each file's rows are replaced as a whole when the file is read again,
so a re-landed file never leaves duplicates behind.
"""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

# Every field silver reads. With inferColumnTypes off they are all strings anyway; the
# hints make sure the fields exist in the schema even when the few files sampled for
# schema inference happen to lack them.
SCHEMA_HINTS = ", ".join(
    [
        "safetyreportid STRING",
        "safetyreportversion STRING",
        "receivedate STRING",
        "receiptdate STRING",
        "serious STRING",
        "seriousnessdeath STRING",
        "seriousnesshospitalization STRING",
        "primarysourcecountry STRING",
        "patient.patientonsetage STRING",
        "patient.patientsex STRING",
        "patient.drug ARRAY<STRUCT<"
        "medicinalproduct: STRING, "
        "drugcharacterization: STRING, "
        "drugindication: STRING, "
        "activesubstance: STRUCT<activesubstancename: STRING>>>",
        "patient.reaction ARRAY<STRUCT<reactionmeddrapt: STRING, reactionoutcome: STRING>>",
    ]
)


def add_lineage(df: DataFrame) -> DataFrame:
    """Add _source_file (the file a row came from) and _ingested_at (when it was loaded).

    _source_file is what lets a re-read file replace exactly its own rows.
    """
    return df.withColumn("_source_file", F.col("_metadata.file_path")).withColumn(
        "_ingested_at", F.current_timestamp()
    )


def replace_condition(paths: list[str]) -> str:
    """The replaceWhere condition that selects every row from these files.

    File paths go into SQL text, so a single quote in a name is doubled.
    """
    quoted = ", ".join("'" + path.replace("'", "''") + "'" for path in paths)
    return f"_source_file IN ({quoted})"
