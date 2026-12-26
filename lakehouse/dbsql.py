"""Run one read-only SQL statement on the workspace's SQL warehouse.

Read-only on purpose: a command that can only read can be allowed without a
permission prompt and still never change data. Auth comes from the Databricks
CLI profile (default "openfda"); nothing secret is printed.

    python -m lakehouse.dbsql "SELECT count(*) FROM workspace.dev_silver.adverse_events" --scalar
"""
import argparse
import os
import re
import sys

ALLOWED_FIRST_WORDS = {"SELECT", "WITH", "SHOW", "DESCRIBE", "LIST"}
# A WITH can end in a write (WITH ... INSERT), so for WITH these words are banned.
WRITE_WORDS = ["INSERT", "MERGE", "UPDATE", "DELETE", "DROP", "CREATE", "ALTER", "TRUNCATE"]
WRITE_PATTERN = re.compile(r"\b(" + "|".join(WRITE_WORDS) + r")\b", re.IGNORECASE)


def check_read_only(sql: str) -> None:
    """Raise ValueError unless sql is one statement that only reads."""
    text = sql.strip()
    # One trailing semicolon is fine; any other semicolon means a second statement.
    if text.endswith(";"):
        text = text[:-1].rstrip()
    if ";" in text:
        raise ValueError("only one statement is allowed")
    words = text.split(None, 1)
    if not words or words[0].upper() not in ALLOWED_FIRST_WORDS:
        raise ValueError("only SELECT, WITH, SHOW, DESCRIBE and LIST statements are allowed")
    if words[0].upper() == "WITH" and WRITE_PATTERN.search(text):
        raise ValueError("a WITH statement may not contain a write keyword")


def format_rows(rows) -> str:
    """Rows as tab-separated lines, with None shown as NULL."""
    lines = []
    for row in rows:
        lines.append("\t".join("NULL" if value is None else str(value) for value in row))
    return "\n".join(lines)


def query(sql: str) -> list[tuple]:
    """Run a read-only statement on the SQL warehouse and return its rows."""
    check_read_only(sql)
    # Imported here so the tests and the check above need neither package.
    from databricks import sql as databricks_sql
    from databricks.sdk.core import Config

    profile = os.environ.get("DATABRICKS_CONFIG_PROFILE", "openfda")
    config = Config(profile=profile)
    warehouse_id = _warehouse_id(config)
    with databricks_sql.connect(
        server_hostname=config.host.replace("https://", ""),
        http_path=f"/sql/1.0/warehouses/{warehouse_id}",
        credentials_provider=lambda: config.authenticate,
    ) as connection, connection.cursor() as cursor:
        cursor.execute(sql)
        return [tuple(row) for row in cursor.fetchall()]


def _warehouse_id(config) -> str:
    """The workspace's SQL warehouse; Free Edition has exactly one."""
    from databricks.sdk import WorkspaceClient

    warehouses = list(WorkspaceClient(config=config).warehouses.list())
    if len(warehouses) != 1:
        raise RuntimeError(f"expected exactly one SQL warehouse, found {len(warehouses)}")
    return warehouses[0].id


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description="Run one read-only SQL statement.")
    parser.add_argument("sql")
    parser.add_argument("--scalar", action="store_true", help="print only the first value")
    args = parser.parse_args(argv)
    try:
        rows = query(args.sql)
    except ValueError as error:
        print(f"refused: {error}", file=sys.stderr)
        return 2
    if args.scalar:
        print("NULL" if not rows or rows[0][0] is None else rows[0][0])
    else:
        print(format_rows(rows))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
