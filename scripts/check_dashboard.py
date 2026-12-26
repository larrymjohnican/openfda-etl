"""Run every dataset query of a dashboard file against one catalog and schema prefix.

    python scripts/check_dashboard.py src/dashboards/openfda.lvdash.json \
        --catalog workspace --schema-prefix crew_t7_

Exits 0 only if every dataset query returns at least one row, so a dashboard with a
broken or empty dataset cannot pass. Queries run read-only through lakehouse.dbsql.
"""
import argparse
import json
import sys
from pathlib import Path

# Run as a plain script, so the repository root (where lakehouse/ lives) is not on the path.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from lakehouse import dashboard, dbsql
from lakehouse.config import Names


def main(argv: list[str], run_query=dbsql.query) -> int:
    """Check the dashboard file and print one line per dataset. Returns the exit code."""
    parser = argparse.ArgumentParser(description="Run every dashboard dataset query against a prefix.")
    parser.add_argument("dashboard_file")
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--schema-prefix", required=True)
    args = parser.parse_args(argv)

    spec = json.loads(Path(args.dashboard_file).read_text())
    names = Names(args.catalog, args.schema_prefix)
    failures = dashboard.check_datasets(spec, names, run_query)

    for name, _ in dashboard.dataset_queries(spec):
        failed = any(message.startswith(f"{name}:") for message in failures)
        print(f"{'FAIL' if failed else 'ok  '} {name}")
    for message in failures:
        print(message)
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
