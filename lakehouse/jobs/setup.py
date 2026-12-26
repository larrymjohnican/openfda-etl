"""Job task setup: create the schemas, volumes and tables if they are missing.

Entry scripts run as plain files, so Python does not put the bundle root on its
path. Serverless runs a script with exec(), which leaves `__file__` undefined but
sets sys.argv[0] to the script's full path. Adding the bundle root (two folders up
from that path) is how every entry script makes `lakehouse` and `pipeline`
importable, on serverless and on a laptop alike.
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(sys.argv[0]).resolve().parents[2]))

from pyspark.sql import SparkSession

from lakehouse.jobs.common import names_from_args, parse_job_args, run_entry
from lakehouse.setup import run_setup


def main(argv: list[str]) -> None:
    names = names_from_args(parse_job_args(argv))
    run_setup(SparkSession.builder.getOrCreate(), names)
    print(f"setup: schemas and volumes are ready in {names.catalog} (prefix '{names.prefix}')")


if __name__ == "__main__":
    run_entry(main, sys.argv[1:])
