"""The platform probe: prove Databricks can do what the pipeline will ask of it.

Each check returns one line of text or raises. run_checks prints one PASS or FAIL
line per finding. The findings are copied into docs/databricks-free-edition.md.
The job entry script lakehouse/jobs/probe.py only calls run_probe.
"""
import importlib.metadata
import io
import shutil
import sys
import time
import zipfile
from pathlib import Path

import requests
from pyspark.sql import functions as F

from lakehouse.config import Names
from lakehouse.jobs.common import load_api_key, redact_known

BULK_PART_URL = "https://download.open.fda.gov/drug/event/2026q3/drug-event-0018-of-0036.json.zip"
PACKAGES = ["requests", "tenacity", "python-dotenv", "ijson"]


def check_versions(spark) -> str:
    return f"Spark {spark.version}, Python {sys.version.split()[0]}"


def check_dependencies() -> str:
    """The versions of the packages the jobs' environment installs."""
    return ", ".join(f"{name}=={importlib.metadata.version(name)}" for name in PACKAGES)


def check_secret() -> str:
    # The key goes into the environment for pipeline.ingest and is hidden from all output.
    if not load_api_key():
        raise RuntimeError("secret openfda/api_key is missing or empty")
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
    seconds = time.time() - started
    return f"bulk part 18 of 2026 Q3 downloaded: {len(response.content)} bytes in {seconds:.1f}s, holds {names}"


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


def build_checks(spark, names: Names) -> list:
    """The findings in order, as (label, function) pairs."""
    return [
        ("versions", lambda: check_versions(spark)),
        ("dependencies", check_dependencies),
        ("secret", check_secret),
        ("openfda api", check_api),
        ("bulk download", check_bulk_download),
        ("auto loader", lambda: check_auto_loader(spark, names)),
    ]


def run_checks(checks: list) -> int:
    """Run every check, print one line each, and return how many failed."""
    failed = 0
    for label, check in checks:
        try:
            print(f"PASS {label}: {check()}", flush=True)
        except Exception as error:  # noqa: BLE001  a probe reports every failure, then fails
            failed += 1
            # Error text can hold the request URL, so the key is hidden before printing.
            print(redact_known(f"FAIL {label}: {type(error).__name__}: {error}"), flush=True)
    return failed


def run_probe(spark, names: Names) -> int:
    """Run all findings; the return value is the job's exit code (0 only if all pass)."""
    return 1 if run_checks(build_checks(spark, names)) else 0
