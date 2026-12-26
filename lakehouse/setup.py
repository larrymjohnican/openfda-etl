"""Create schemas, volumes and tables from the DDL files in lakehouse/sql/.

The files are plain SQL, the counterpart of sql/schema.sql for SQL Server. They
are written so running them twice changes nothing.
"""
from pathlib import Path

from lakehouse.config import Names

SQL_DIR = Path(__file__).parent / "sql"


def setup_statements(names: Names) -> list[str]:
    """Every statement from lakehouse/sql/*.sql, in file-name order, ready to run."""
    statements = []
    for path in sorted(SQL_DIR.glob("*.sql")):
        text = path.read_text()
        # Drop comment lines first so a semicolon inside a comment can't split a statement.
        lines = [line for line in text.splitlines() if not line.strip().startswith("--")]
        filled = "\n".join(lines).replace("{catalog}", names.catalog).replace("{prefix}", names.prefix)
        for statement in filled.split(";"):
            if statement.strip():
                statements.append(statement.strip())
    return statements


def run_setup(spark, names: Names) -> None:
    """Run every setup statement, one at a time."""
    for statement in setup_statements(names):
        spark.sql(statement)
