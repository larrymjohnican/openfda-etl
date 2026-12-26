"""Job task probe: prove the platform can do what the pipeline will ask of it.

Exits non-zero unless every finding passes. The checks live in lakehouse/probe.py.
"""
import sys
from pathlib import Path

# Same one way as setup.py: serverless has no __file__, but sys.argv[0] is the script path.
sys.path.insert(0, str(Path(sys.argv[0]).resolve().parents[2]))

from pyspark.sql import SparkSession

from lakehouse.jobs.common import names_from_args, parse_job_args, run_entry
from lakehouse.probe import run_probe


def main(argv: list[str]) -> int:
    names = names_from_args(parse_job_args(argv))
    return run_probe(SparkSession.builder.getOrCreate(), names)


if __name__ == "__main__":
    run_entry(main, sys.argv[1:])
