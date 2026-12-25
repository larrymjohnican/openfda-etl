"""Job task probe: prove the platform can do what the pipeline will ask of it.

Prints one PASS or FAIL line per finding and exits non-zero unless all pass.
The findings are copied into docs/databricks-free-edition.md.
"""
import io
import os
import shutil
import sys
import time
import zipfile
from pathlib import Path

# Same one way as setup.py: serverless has no __file__, but sys.argv[0] is the script path.
sys.path.insert(0, str(Path(sys.argv[0]).resolve().parents[2]))

import requests
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from lakehouse.config import Names
from lakehouse.jobs.common import exit_if_failed, names_from_args, parse_job_args

BULK_PART_URL = "https://download.open.fda.gov/drug/event/2026q3/drug-event-0018-of-0036.json.zip"


def check_versions(spark) -> str:
    return f"Spark {spark.version}, Python {sys.version.split()[0]}"


def check_secret() -> str:
    # dbutils exists only on Databricks, so import it here, never at the top.
    from databricks.sdk.runtime import dbutils

    value = dbutils.secrets.get("openfda", "api_key")
    if not value:
        raise RuntimeError("secret openfda/api_key is empty")
    # Hand the key to pipeline.ingest the way the real jobs will. Never print it.
    os.environ["OPENFDA_API_KEY"] = value
    return "secret openfda/api_key is present"


def check_api() -> str:
    from pipeline.ingest import fetch_reports

    data = fetch_reports("20260926", "20260926", limit=1)
    if not data["results"]:
        raise RuntimeError("no report came back for 20260926")
    return f"pipeline.ingest.fetch_reports returned a report (total {data['meta']['results']['total']})"


def check_bulk_download() -> str:
    started = time.time()
    response = requests.get(BULK_PART_URL, timeout=120)
    response.raise_for_status()
    with zipfile.ZipFile(io.BytesIO(response.content)) as archive:
        names = archive.namelist()
    return f"bulk part 18 of 2026 Q3 downloaded: {len(response.content)} bytes in {time.time() - started:.1f}s, holds {names}"


def _write_probe_file(path: Path) -> None:
    path.write_text('{"id": 1, "note": "first"}\n{"id": 2, "note": "second"}\n')


def _load_with_auto_loader(spark, names: Names, source_dir: Path, table: str) -> None:
    """Auto Loader as incremental batch, replacing each file's rows in one atomic write."""
    checkpoint = f"{names.checkpoints_dir}/probe"

    def replace_file_rows(batch_df, batch_id):
        files = [row[0] for row in batch_df.select("_source_file").distinct().collect()]
        quoted = ", ".join("'" + name.replace("'", "''") + "'" for name in files)
        (
            batch_df.write.format("delta")
            .mode("overwrite")
            .option("replaceWhere", f"_source_file IN ({quoted})")
            .saveAsTable(table)
        )

    stream = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.allowOverwrites", "true")
        .option("cloudFiles.schemaLocation", checkpoint)
        .load(str(source_dir))
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
    )
    (
        stream.writeStream.foreachBatch(replace_file_rows)
        .option("checkpointLocation", checkpoint)
        .trigger(availableNow=True)
        .start()
        .awaitTermination()
    )


def check_auto_loader(spark, names: Names) -> str:
    table = names.table("bronze", "probe_events")
    source_dir = Path(names.incoming_dir) / "probe"
    # Start clean so a repeated probe run proves the same thing as the first.
    shutil.rmtree(source_dir, ignore_errors=True)
    shutil.rmtree(f"{names.checkpoints_dir}/probe", ignore_errors=True)
    spark.sql(f"DROP TABLE IF EXISTS {table}")
    source_dir.mkdir(parents=True)
    probe_file = source_dir / "probe_events.jsonl"

    _write_probe_file(probe_file)
    _load_with_auto_loader(spark, names, source_dir, table)
    first = spark.table(table)
    if first.count() != 2:
        raise RuntimeError(f"expected 2 rows after the first load, found {first.count()}")
    first_stamp = first.agg(F.max("_ingested_at")).first()[0]

    # Rewrite the same file: Auto Loader must read it again and replace its rows.
    time.sleep(5)
    _write_probe_file(probe_file)
    _load_with_auto_loader(spark, names, source_dir, table)
    second = spark.table(table)
    rows = second.count()
    second_stamp = second.agg(F.max("_ingested_at")).first()[0]
    if rows != 2:
        raise RuntimeError(f"expected 2 rows after the rewrite, found {rows}")
    if not second_stamp > first_stamp:
        raise RuntimeError("the rewritten file was not read again (_ingested_at did not change)")
    return "Auto Loader availableNow + foreachBatch + allowOverwrites + replaceWhere: rewrite re-read, 2 rows, newer _ingested_at"


def main(argv: list[str]) -> int:
    names = names_from_args(parse_job_args(argv))
    spark = SparkSession.builder.getOrCreate()
    checks = [
        ("versions", lambda: check_versions(spark)),
        ("secret", check_secret),
        ("openfda api", check_api),
        ("bulk download", check_bulk_download),
        ("auto loader", lambda: check_auto_loader(spark, names)),
    ]
    failed = 0
    for label, check in checks:
        try:
            print(f"PASS {label}: {check()}", flush=True)
        except Exception as error:  # noqa: BLE001  a probe reports every failure, then exits non-zero
            failed += 1
            print(f"FAIL {label}: {type(error).__name__}: {error}", flush=True)
    return 1 if failed else 0


if __name__ == "__main__":
    exit_if_failed(main(sys.argv[1:]))
