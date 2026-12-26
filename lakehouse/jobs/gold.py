"""Job task gold: rebuild the three gold tables from silver.

The work lives in lakehouse/gold_write.py. Same entry-script pattern as bronze.py: the
bundle root comes from sys.argv[0] because serverless runs scripts with exec() and no __file__.
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(sys.argv[0]).resolve().parents[2]))

from pyspark.sql import SparkSession

from lakehouse.gold_write import run_gold
from lakehouse.jobs.common import (
    coverage_from_args,
    names_from_args,
    parse_job_args,
    run_entry,
)


def main(argv: list[str]) -> None:
    args = parse_job_args(argv)
    names = names_from_args(args)
    start, end, min_reports = coverage_from_args(args)  # bad values fail before Spark starts
    run_gold(SparkSession.builder.getOrCreate(), names, start, end, min_reports)


if __name__ == "__main__":
    run_entry(main, sys.argv[1:])
