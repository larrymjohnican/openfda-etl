"""Job task silver: flatten and validate new bronze rows into the silver tables.

The work lives in lakehouse/silver_write.py. Same entry-script pattern as bronze.py: the
bundle root comes from sys.argv[0] because serverless runs scripts with exec() and no __file__.
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(sys.argv[0]).resolve().parents[2]))

from pyspark.sql import SparkSession

from lakehouse.jobs.common import names_from_args, parse_job_args, run_entry
from lakehouse.silver_write import run_silver


def main(argv: list[str]) -> None:
    names = names_from_args(parse_job_args(argv))
    run_silver(SparkSession.builder.getOrCreate(), names)


if __name__ == "__main__":
    run_entry(main, sys.argv[1:])
