"""Bronze: load landed openFDA files into bronze.drug_events with Auto Loader.

Bronze keeps each report as openFDA sent it (every leaf value a string) and adds two
lineage columns. Each file's rows are replaced as a whole when the file is read again,
so a re-landed file never leaves duplicates behind.
"""
from pathlib import Path

from pyspark.errors import PySparkException
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from lakehouse.config import Names

# Every field silver reads. With inferColumnTypes off they are all strings anyway; the
# hints make sure the fields exist in the schema even when the few files sampled for
# schema inference happen to lack them.
_REPORT_HINTS = (
    "safetyreportid STRING, safetyreportversion STRING, receivedate STRING, "
    "receiptdate STRING, serious STRING, seriousnessdeath STRING, "
    "seriousnesshospitalization STRING, primarysourcecountry STRING"
)
_PATIENT_HINTS = "patient.patientonsetage STRING, patient.patientsex STRING"
_DRUG_TYPE = (
    "STRUCT<medicinalproduct: STRING, drugcharacterization: STRING, drugindication: STRING, "
    "activesubstance: STRUCT<activesubstancename: STRING>>"
)
_REACTION_TYPE = "STRUCT<reactionmeddrapt: STRING, reactionoutcome: STRING>"
SCHEMA_HINTS = _REPORT_HINTS  # EXPERIMENT: patient hints removed to see the inferred schema


def add_lineage(df: DataFrame) -> DataFrame:
    """Add _source_file (the file a row came from) and _ingested_at (when it was loaded).

    _source_file is what lets a re-read file replace exactly its own rows.
    """
    return df.withColumn("_source_file", F.col("_metadata.file_path")).withColumn(
        "_ingested_at", F.current_timestamp()
    )


def has_landed_files(incoming_dir: str) -> bool:
    """True when the folder, or any folder under it, holds at least one *.jsonl.gz file.

    Auto Loader cannot infer a schema from an empty folder, so bronze checks first.
    """
    return any(Path(incoming_dir).rglob("*.jsonl.gz"))


def reader_options(names: Names) -> dict[str, str]:
    """The Auto Loader options, in one place so each one can be explained.

    - inferColumnTypes=false: every leaf is a string; silver validates and types them.
    - schemaEvolutionMode=rescue: a field the schema does not know goes into
      _rescued_data instead of failing the stream, so nothing is lost.
    - allowOverwrites=true: a file rewritten in place is read again.
    - schemaLocation: where the inferred schema is kept (next to the checkpoint).
    """
    return {
        "cloudFiles.format": "json",
        "pathGlobFilter": "*.jsonl.gz",
        "cloudFiles.inferColumnTypes": "false",
        "cloudFiles.schemaEvolutionMode": "rescue",
        "cloudFiles.allowOverwrites": "true",
        "cloudFiles.schemaHints": SCHEMA_HINTS,
        "cloudFiles.schemaLocation": _checkpoint_dir(names),
    }


def limit_schema_sampling(spark) -> bool:
    """Ask Auto Loader to infer the schema from at most five files; True if it was set.

    Auto Loader takes this limit from a Spark setting; as a reader option it is rejected
    as unknown. Serverless answers CONFIG_NOT_AVAILABLE for the setting, and a refused
    limit must not fail bronze, so then bronze goes on with Auto Loader's default sample.
    """
    try:
        spark.conf.set("spark.databricks.cloudFiles.schemaInference.sampleSize.numFiles", "5")
    except PySparkException as error:
        print(f"bronze: schema sample limit not available here, using the default sample ({error})")
        return False
    return True


def _checkpoint_dir(names: Names) -> str:
    return f"{names.checkpoints_dir}/bronze"


def make_batch_writer(names: Names):
    """Build the foreachBatch function: write one micro-batch, replacing its files' rows.

    replaceWhere deletes the old rows of exactly the files in the batch and inserts the
    batch, in one atomic write. If the batch is processed twice, the second write
    replaces the first, so at-least-once processing is harmless.
    """
    table = names.table("bronze", "drug_events")

    def write_batch(batch_df: DataFrame, batch_id: int) -> None:
        files = [row[0] for row in batch_df.select("_source_file").distinct().collect()]
        if not files:
            return  # an empty batch has nothing to replace, and "IN ()" is invalid SQL
        (
            batch_df.write.format("delta")
            .mode("overwrite")
            .option("replaceWhere", replace_condition(files))
            .saveAsTable(table)
        )

    return write_batch


def run_bronze(spark, names: Names) -> None:
    """Load every new or rewritten file under incoming/ into bronze.drug_events.

    Runs Auto Loader as an incremental batch (availableNow): it reads what is new,
    writes it, and returns when the stream has finished.
    """
    if not has_landed_files(names.incoming_dir):
        print("bronze: nothing landed yet, nothing to load")
        return
    limit_schema_sampling(spark)
    stream = (
        spark.readStream.format("cloudFiles")
        .options(**reader_options(names))
        .load(names.incoming_dir)
    )
    (
        add_lineage(stream)
        .writeStream.foreachBatch(make_batch_writer(names))
        .option("checkpointLocation", _checkpoint_dir(names))
        .trigger(availableNow=True)
        .start()
        .awaitTermination()
    )


def replace_condition(paths: list[str]) -> str:
    """The replaceWhere condition that selects every row from these files.

    File paths go into SQL text, so a single quote in a name is doubled.
    """
    quoted = ", ".join("'" + path.replace("'", "''") + "'" for path in paths)
    return f"_source_file IN ({quoted})"
