"""dbsql is read-only by design, so it can be allowed without a permission prompt."""
import pytest

from lakehouse import dbsql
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


@pytest.mark.parametrize("sql", ["DROP SCHEMA workspace.crew_t1_bronze", "SELECT 1; DROP TABLE t"])
def test_query_refuses_writes_before_touching_the_workspace(sql, monkeypatch):
    # query() must call check_read_only first. Config and connect fail the test if reached,
    # so removing the guard from query() makes this test fail, with no network involved.
    def must_not_be_called(*args, **kwargs):
        raise AssertionError("query() reached the workspace with a statement that writes")

    monkeypatch.setattr("databricks.sdk.core.Config", must_not_be_called)
    monkeypatch.setattr("databricks.sql.connect", must_not_be_called)
    monkeypatch.setattr(dbsql, "_warehouse_id", must_not_be_called)
    with pytest.raises(ValueError):
        dbsql.query(sql)


def test_a_write_word_inside_a_longer_word_is_not_a_write():
    # "created_at" contains "create" but is not the CREATE keyword.
    check_read_only("WITH a AS (SELECT 1 AS created_at) SELECT created_at FROM a")
