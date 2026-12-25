"""Shared by every job entry script: read the job parameters, build the names."""
import argparse

from lakehouse.config import Names

# Databricks passes job parameters as strings; a blank string means "not set".
_OPTIONS = [
    "catalog",
    "schema_prefix",
    "start_date",
    "end_date",
    "quarter",
    "parts",
    "force",
    "coverage_start",
    "coverage_end",
    "min_reports",
    "max_days_per_run",
]


def parse_job_args(argv: list[str]) -> argparse.Namespace:
    """Read --name=value job parameters. Every option is a string, default blank."""
    parser = argparse.ArgumentParser()
    for option in _OPTIONS:
        parser.add_argument(f"--{option}", default="")
    return parser.parse_args(argv)


def names_from_args(args: argparse.Namespace) -> Names:
    """The catalog and prefix the job was started with, as a Names."""
    return Names(args.catalog, args.schema_prefix)
