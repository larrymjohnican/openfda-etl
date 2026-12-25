"""Job task setup: create the schemas, volumes and tables if they are missing.

Entry scripts run as plain files, so Python puts only this file's folder on its
path. Adding the bundle root (two folders up) is how every entry script makes
`lakehouse` and `pipeline` importable, on serverless and on a laptop alike.
"""
import sys
from pathlib import Path

import os
raise RuntimeError(f"DIAG argv={sys.argv} cwd={os.getcwd()} path={sys.path[:6]} g={[k for k in globals() if 'file' in k.lower()]}")
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pyspark.sql import SparkSession

from lakehouse.jobs.common import names_from_args, parse_job_args
from lakehouse.setup import run_setup


def main(argv: list[str]) -> None:
    names = names_from_args(parse_job_args(argv))
    run_setup(SparkSession.builder.getOrCreate(), names)
    print(f"setup: schemas and volumes are ready in {names.catalog} (prefix '{names.prefix}')")


if __name__ == "__main__":
    main(sys.argv[1:])
