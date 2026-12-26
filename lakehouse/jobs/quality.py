"""Job task quality: check the gold tables and fail the job if they look wrong.

The checks live in lakehouse/quality.py and the runner in lakehouse/gold_write.py. A failed
check raises RuntimeError listing every message, which fails the task and sends the email.
Same entry-script pattern as bronze.py.
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(sys.argv[0]).resolve().parents[2]))

from pyspark.sql import SparkSession

from lakehouse.gold_write import run_quality
from lakehouse.jobs.common import (
    coverage_from_args,
    names_from_args,
    parse_job_args,
    run_entry,
)


def main(argv: list[str]) -> None:
    args = parse_job_args(argv)
    names = names_from_args(args)
    start, end, min_reports = coverage_from_args(args)
    run_quality(SparkSession.builder.getOrCreate(), names, start, end, min_reports)


if __name__ == "__main__":
    run_entry(main, sys.argv[1:])
