"""silver_write: the SQL text it builds, and the order of its steps.

MERGE and DELETE need Delta tables, which only exist on Databricks, so the SQL is
tested by reading the strings and the writes are proven by the live checks.
"""
from pyspark.sql import functions as F

from lakehouse import silver_write
from lakehouse.config import Names
from lakehouse.setup import setup_statements
from lakehouse.silver_write import (
    advance_progress_sql,
    delete_children_sql,
    delete_rejected_sql,
    latest_ingest_sql,
    merge_adverse_events_sql,
    new_rows_sql,
    read_progress_sql,
)

NAMES = Names("workspace", "crew_t6_")
BRONZE = "workspace.crew_t6_bronze.drug_events"
PROGRESS = "workspace.crew_t6_silver.load_progress"


def test_silver_ddl_creates_all_six_tables_if_not_exists():
    statements = setup_statements(NAMES)
    for table in ("adverse_events", "event_drugs", "event_reactions", "rejected_reports", "fda_codes", "load_progress"):
        assert any(
            s.startswith("CREATE TABLE IF NOT EXISTS") and f"workspace.crew_t6_silver.{table} " in s
            for s in statements
        ), table


def test_read_progress_sql_reads_the_one_row_as_text():
    sql = read_progress_sql(NAMES)
    assert PROGRESS in sql
    assert "date_format" in sql


def test_latest_ingest_sql_without_progress_reads_all_of_bronze():
    sql = latest_ingest_sql(NAMES, None)
    assert BRONZE in sql
    assert "max(_ingested_at)" in sql
    assert "TIMESTAMP '" not in sql


def test_latest_ingest_sql_only_looks_after_the_old_progress():
    sql = latest_ingest_sql(NAMES, "2026-12-02 10:00:00.123456")
    assert "_ingested_at > TIMESTAMP '2026-12-02 10:00:00.123456'" in sql


def test_new_rows_sql_is_bounded_on_both_sides():
    sql = new_rows_sql(NAMES, "2026-12-01 00:00:00.000000", "2026-12-02 00:00:00.000000")
    assert BRONZE in sql
    assert "_ingested_at > TIMESTAMP '2026-12-01 00:00:00.000000'" in sql
    assert "_ingested_at <= TIMESTAMP '2026-12-02 00:00:00.000000'" in sql


def test_new_rows_sql_on_the_first_run_has_no_lower_bound():
    sql = new_rows_sql(NAMES, None, "2026-12-02 00:00:00.000000")
    assert "_ingested_at >" not in sql
    assert "_ingested_at <= TIMESTAMP '2026-12-02 00:00:00.000000'" in sql


def test_delete_rejected_sql_replaces_the_rows_of_the_batchs_files():
    sql = delete_rejected_sql("t_rejected", "v_batch")
    assert sql.startswith("DELETE FROM t_rejected")
    assert "_source_file IN (SELECT DISTINCT _source_file FROM v_batch)" in sql


def test_delete_children_sql_deletes_only_the_winning_reports():
    sql = delete_children_sql("t_drugs", "v_winners")
    assert sql.startswith("DELETE FROM t_drugs")
    assert "safetyreportid IN (SELECT safetyreportid FROM v_winners)" in sql


def test_merge_updates_matches_and_inserts_the_rest():
    sql = merge_adverse_events_sql("t_events", "v_winners")
    assert sql.startswith("MERGE INTO t_events")
    assert "USING v_winners" in sql
    assert "target.safetyreportid = source.safetyreportid" in sql
    assert "WHEN MATCHED THEN UPDATE SET *" in sql
    assert "WHEN NOT MATCHED THEN INSERT *" in sql
    assert "DELETE" not in sql


def test_advance_progress_sql_replaces_the_single_row_in_one_statement():
    sql = advance_progress_sql(NAMES, "2026-12-02 00:00:00.000000")
    assert sql.startswith(f"INSERT OVERWRITE {PROGRESS}")
    assert "TIMESTAMP '2026-12-02 00:00:00.000000'" in sql


def bronze_shaped(spark):
    """Three reports: one valid, one with a bad date, one duplicate of the first in the same file."""
    rows = [
        ("1", "20260926", "2026-12-02", "1"),
        ("1", "20260926", "2026-12-02", "2"),
        ("2", "not-a-date", "2026-12-02", "1"),
    ]
    frame = spark.createDataFrame(rows, "safetyreportid string, receivedate string, receiptdate string, safetyreportversion string")
    return frame.withColumn("_source_file", F.lit("f.jsonl")).withColumn("_ingested_at", F.lit("2026-12-02 00:00:00").cast("timestamp"))


def test_run_silver_runs_the_four_steps_in_order_with_progress_last(spark, monkeypatch):
    calls = []
    batch = bronze_shaped(spark)
    monkeypatch.setattr(silver_write, "reload_fda_codes", lambda s, n: calls.append("fda_codes"))
    monkeypatch.setattr(silver_write, "read_batch", lambda s, n: (batch, "2026-12-02 00:00:00.000000"))
    monkeypatch.setattr(silver_write, "replace_rejected", lambda s, n, b, r: calls.append("rejected"))
    monkeypatch.setattr(silver_write, "replace_children", lambda s, n, w: calls.append("children"))
    monkeypatch.setattr(silver_write, "merge_reports", lambda s, n, w: calls.append("merge"))
    monkeypatch.setattr(silver_write, "advance_progress", lambda s, n, p: calls.append(("progress", p)))

    result = silver_write.run_silver(spark, NAMES)

    assert calls == ["fda_codes", "rejected", "children", "merge", ("progress", "2026-12-02 00:00:00.000000")]
    # 3 bronze rows: 1 bad date and 1 duplicate are rejected, 1 survives.
    assert result == {"bronze_rows": 3, "valid": 1, "rejected": 2, "reports_merged": 1}


def test_run_silver_with_nothing_new_changes_no_table_but_the_codes(spark, monkeypatch):
    calls = []
    monkeypatch.setattr(silver_write, "reload_fda_codes", lambda s, n: calls.append("fda_codes"))
    monkeypatch.setattr(silver_write, "read_batch", lambda s, n: None)
    for step in ("replace_rejected", "replace_children", "merge_reports", "advance_progress"):
        monkeypatch.setattr(silver_write, step, lambda *a, step=step: calls.append(step))

    result = silver_write.run_silver(spark, NAMES)

    assert calls == ["fda_codes"]
    assert result == {"bronze_rows": 0, "valid": 0, "rejected": 0, "reports_merged": 0}


def test_progress_is_not_moved_when_a_step_fails(spark, monkeypatch):
    calls = []
    monkeypatch.setattr(silver_write, "reload_fda_codes", lambda s, n: None)
    monkeypatch.setattr(silver_write, "read_batch", lambda s, n: (bronze_shaped(spark), "2026-12-02 00:00:00.000000"))
    monkeypatch.setattr(silver_write, "replace_rejected", lambda s, n, b, r: None)
    monkeypatch.setattr(silver_write, "replace_children", lambda s, n, w: None)

    def failing_merge(s, n, w):
        raise RuntimeError("merge failed")

    monkeypatch.setattr(silver_write, "merge_reports", failing_merge)
    monkeypatch.setattr(silver_write, "advance_progress", lambda s, n, p: calls.append("progress"))

    try:
        silver_write.run_silver(spark, NAMES)
    except RuntimeError:
        pass
    assert calls == []
