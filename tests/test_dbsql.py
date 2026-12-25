"""dbsql is read-only by design, so it can be allowed without a permission prompt."""
import pytest

from lakehouse.dbsql import check_read_only, format_rows


def test_format_rows_is_tab_separated_with_null():
    assert format_rows([(1, None)]) == "1\tNULL"


def test_format_rows_one_line_per_row():
    assert format_rows([(1, "a"), (2, "b")]) == "1\ta\n2\tb"


@pytest.mark.parametrize(
    "sql",
    [
        "  select 1",
        "WITH a AS (SELECT 1) SELECT * FROM a",
        "SHOW TABLES IN workspace.crew_t1_bronze",
        "DESCRIBE TABLE workspace.crew_t1_bronze.probe_events",
        "LIST '/Volumes/workspace/crew_t1_bronze/landing'",
        "SELECT 1;",
    ],
)
def test_read_only_statements_pass(sql):
    check_read_only(sql)


@pytest.mark.parametrize(
    "sql",
    [
        "DROP SCHEMA x",
        "SELECT 1; DROP TABLE t",
        "WITH a AS (SELECT 1) INSERT INTO t SELECT * FROM a",
        "WITH a AS (SELECT 1) MERGE INTO t USING a ON 1=1 WHEN MATCHED THEN DELETE",
        "INSERT INTO t VALUES (1)",
        "",
        "   ",
    ],
)
def test_writes_and_multiple_statements_are_refused(sql):
    with pytest.raises(ValueError):
        check_read_only(sql)


def test_a_write_word_inside_a_longer_word_is_not_a_write():
    # "created_at" contains "create" but is not the CREATE keyword.
    check_read_only("WITH a AS (SELECT 1 AS created_at) SELECT created_at FROM a")
