"""Read the dashboard file's dataset queries and run them against a real prefix.

The dashboard JSON names its tables bare (FROM weekly_trends): the bundle's
dataset_catalog and dataset_schema fill in the rest, so one file serves every
prefix. That also means the queries cannot be run as written from a script, so
`qualify` adds the catalog and gold schema, and `check_datasets` runs each one.
"""
import re
from collections.abc import Callable

from lakehouse.config import Names

# A table name is whatever follows FROM or JOIN. The dashboard queries are written by
# hand in this repo and use no table functions, so this plain pattern is enough.
_TABLE = re.compile(r"\b(FROM|JOIN)\s+([A-Za-z_][\w.]*)", re.IGNORECASE)


def dataset_queries(spec: dict) -> list[tuple[str, str]]:
    """(dataset name, SQL text) for each dataset. queryLines are joined as they are."""
    return [(d["name"], "".join(d["queryLines"])) for d in spec["datasets"]]


def tables_read(sql: str) -> list[str]:
    """Table names the query reads, in order of appearance."""
    return [match.group(2) for match in _TABLE.finditer(sql)]


def qualify(sql: str, names: Names) -> str:
    """The same query with each bare table name replaced by its full gold name."""
    return _TABLE.sub(lambda m: f"{m.group(1)} {names.table('gold', m.group(2))}", sql)


def check_datasets(spec: dict, names: Names, run_query: Callable[[str], list[tuple]]) -> list[str]:
    """Run every dataset query and return one message per dataset that fails.

    A dataset fails when its query raises or returns no rows, because the widgets
    on it would then show nothing. The query is wrapped in a count so only one
    number comes back; the comment after it names the dataset.
    """
    failures = []
    for name, sql in dataset_queries(spec):
        wrapped = f"SELECT count(*) AS n FROM ({qualify(sql, names)}) /* {name} */"
        try:
            rows = run_query(wrapped)
        except Exception as error:  # noqa: BLE001  report every dataset, not only the first bad one
            failures.append(f"{name}: query failed: {error}")
            continue
        if not rows or not rows[0][0]:
            failures.append(f"{name}: returned no rows")
    return failures
