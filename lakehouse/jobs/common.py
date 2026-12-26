"""Shared by every job entry script: read the job parameters, build the names."""
import argparse
import logging
import os
import re
import sys
import traceback
from datetime import date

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


def exit_if_failed(code: int) -> None:
    """Exit with a non-zero code, and do nothing at all when the code is 0.

    Serverless runs a script with exec(), and a sys.exit(0) there is reported as a
    failed task ("SystemExit: 0"). So success must simply return.
    """
    if code:
        sys.exit(code)


def names_from_args(args: argparse.Namespace) -> Names:
    """The catalog and prefix the job was started with, as a Names."""
    return Names(args.catalog, args.schema_prefix)


# What gold uses when a job parameter is blank (spec 6.6 and 6.1).
DEFAULT_COVERAGE_START = date(2026, 7, 1)
DEFAULT_COVERAGE_END = date(2026, 9, 30)
DEFAULT_MIN_REPORTS = 100


def coverage_from_args(args: argparse.Namespace) -> tuple[date, date, int]:
    """The gold window and minimum report count: (coverage_start, coverage_end, min_reports).

    A blank parameter means "not set" and gets the default. A bad value raises
    ValueError before any table is touched.
    """
    start = date.fromisoformat(args.coverage_start) if args.coverage_start else DEFAULT_COVERAGE_START
    end = date.fromisoformat(args.coverage_end) if args.coverage_end else DEFAULT_COVERAGE_END
    min_reports = int(args.min_reports) if args.min_reports else DEFAULT_MIN_REPORTS
    if start > end:
        raise ValueError(f"coverage_start {start} is after coverage_end {end}")
    if min_reports < 1:
        raise ValueError(f"min_reports must be at least 1, got {min_reports}")
    return start, end, min_reports


# ---- keeping the openFDA key out of output -------------------------------------
#
# requests puts the whole URL, including ?api_key=..., into the text of its errors,
# and pipeline.ingest (which may not be edited) logs that text on every retry. So the
# key is hidden here: in log records, and in any error a job prints.

# The key loaded by use_api_key, remembered so run_entry can hide it in a traceback.
_api_key = ""
_API_KEY_IN_URL = re.compile(r"(api_key=)[^&\s\"']+")


def redact(text: str, secret: str) -> str:
    """Replace the secret, and any api_key=... query value, with ***."""
    if secret:
        text = text.replace(secret, "***")
    return _API_KEY_IN_URL.sub(r"\1***", text)


def redact_known(text: str) -> str:
    """redact() with the key that use_api_key loaded, for text a job is about to print."""
    return redact(text, _api_key)


class RedactingFilter(logging.Filter):
    """A log filter that hides the secret in a record's message and traceback."""

    def __init__(self, secret: str):
        super().__init__()
        self.secret = secret

    def filter(self, record: logging.LogRecord) -> bool:
        # Fill in the %s arguments first, so the key cannot hide inside them.
        record.msg = redact(record.getMessage(), self.secret)
        record.args = None
        if record.exc_info:
            # The traceback is formatted later from exc_info; format it now, hidden.
            formatted = logging.Formatter().formatException(record.exc_info)
            record.exc_text = redact(formatted, self.secret)
            record.exc_info = None
        elif record.exc_text:
            record.exc_text = redact(record.exc_text, self.secret)
        return True


def use_api_key(key: str) -> None:
    """Make the key available to pipeline.ingest and hide it from all log output.

    pipeline.ingest reads the key from the OPENFDA_API_KEY environment variable.
    The filter goes on every handler of the root logger, creating one if there is
    none yet, because a filter on a logger does not cover its children's records.
    """
    global _api_key
    _api_key = key
    os.environ["OPENFDA_API_KEY"] = key
    root = logging.getLogger()
    if not root.handlers:
        logging.basicConfig(level=logging.WARNING)
    for handler in root.handlers:
        handler.addFilter(RedactingFilter(key))


def load_api_key(dbutils=None) -> bool:
    """Read secret openfda/api_key and call use_api_key with it; say whether it was there.

    A missing or empty secret returns False, and the caller runs without a key (openFDA
    allows that, with a lower rate limit and smaller pages). `dbutils` is a parameter so
    tests can pass a fake; by default it is the real one, which exists only on Databricks.
    """
    if dbutils is None:
        from databricks.sdk.runtime import dbutils

    try:
        key = dbutils.secrets.get("openfda", "api_key")
    except Exception:  # noqa: BLE001  a missing scope or secret is an error of many types
        key = ""
    if not key:
        # Keyless must really be keyless: pipeline.ingest runs load_dotenv() on import,
        # so a key from a .env file or the environment may already be set. Drop it,
        # rather than send a credential this job did not choose and cannot hide.
        os.environ.pop("OPENFDA_API_KEY", None)
        return False
    use_api_key(key)
    return True


def run_entry(main, argv: list[str]) -> None:
    """Run a job's main(argv); report an error with the key hidden, then exit 1.

    main returns 0 or None for success, or a non-zero exit code. Every entry script
    runs through here, so an error can never print the key in its traceback.
    """
    try:
        code = main(argv)
    except Exception:  # noqa: BLE001  any error must be printed hidden, then fail the task
        print(redact(traceback.format_exc(), _api_key), file=sys.stderr, flush=True)
        sys.exit(1)
    exit_if_failed(code or 0)
