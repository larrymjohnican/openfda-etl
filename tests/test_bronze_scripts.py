"""land_fixture.sh and check_bronze_rerun.sh, run against fakes, never the real Databricks.

A fake `databricks` first on PATH logs every call. A fake python (OPENFDA_PYTHON) answers
`-m lakehouse.dbsql` queries from a list of canned values, and runs real python for
everything else, such as the snippet that builds names from lakehouse.config.
"""
import gzip
import os
import subprocess
import sys
from pathlib import Path

import pytest

SCRIPTS = Path(__file__).parent.parent / "scripts"
LAND = SCRIPTS / "land_fixture.sh"
RERUN = SCRIPTS / "check_bronze_rerun.sh"
FIXTURE = Path(__file__).parent / "fixtures" / "api_sample_2026-09-26.jsonl"


@pytest.fixture
def fakes(tmp_path):
    """A run(script, *args, query_answers=[...]) helper with the fakes in place."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    calls = tmp_path / "calls.log"
    uploads = tmp_path / "uploads"
    uploads.mkdir()
    fake_cli = bin_dir / "databricks"
    # Log the arguments; for `fs cp` also keep a copy of the file being uploaded,
    # because the script deletes its temporary file afterwards.
    fake_cli.write_text(
        "#!/usr/bin/env bash\n"
        f'echo "databricks $*" >> "{calls}"\n'
        'if [[ "$1 $2" == "fs cp" ]]; then\n'
        '  for arg in "$@"; do\n'
        '    if [[ "$arg" != -* && "$arg" != dbfs:* && "$arg" != fs && "$arg" != cp && -f "$arg" ]]; then\n'
        f'      cp "$arg" "{uploads}/uploaded.gz"\n'
        "    fi\n"
        "  done\n"
        "fi\n"
    )
    fake_cli.chmod(0o755)
    answers = tmp_path / "answers.txt"
    fake_python = bin_dir / "fake_python"
    fake_python.write_text(
        "#!/usr/bin/env bash\n"
        'if [[ "$1" == "-m" ]]; then\n'
        f'  echo "dbsql $*" >> "{calls}"\n'
        f'  head -n 1 "{answers}"\n'
        f'  tail -n +2 "{answers}" > "{answers}.rest" && mv "{answers}.rest" "{answers}"\n'
        "else\n"
        f'  exec "{sys.executable}" "$@"\n'
        "fi\n"
    )
    fake_python.chmod(0o755)

    def run(script, *args, query_answers=()):
        answers.write_text("".join(f"{value}\n" for value in query_answers))
        env = {**os.environ, "PATH": f"{bin_dir}:{os.environ['PATH']}", "OPENFDA_PYTHON": str(fake_python)}
        return subprocess.run([str(script), *args], capture_output=True, text=True, env=env, check=False)

    run.calls = lambda: calls.read_text().splitlines() if calls.exists() else []
    run.uploaded = uploads / "uploaded.gz"
    return run


RESCUE = SCRIPTS / "check_bronze_rescue.sh"
EXTRA_NAME = "2026-09-27.jsonl.gz"


@pytest.mark.parametrize("script", [LAND, RERUN, RESCUE])
def test_scripts_are_executable(script):
    assert script.stat().st_mode & 0o111


@pytest.mark.parametrize("prefix", ["openfda_", "crew_t3", "", "crew_t3_; rm -rf /"])
def test_land_fixture_refuses_a_prefix_it_may_not_touch(fakes, prefix):
    result = fakes(LAND, prefix, str(FIXTURE), "2026-09-26.jsonl.gz")

    assert result.returncode != 0
    assert "prefix" in result.stderr.lower()
    assert fakes.calls() == []


@pytest.mark.parametrize("name", ["../x.jsonl.gz", "a/b.jsonl.gz", "plain.jsonl", "x y.jsonl.gz"])
def test_land_fixture_refuses_a_bad_file_name(fakes, name):
    result = fakes(LAND, "crew_t3_", str(FIXTURE), name)

    assert result.returncode != 0
    assert fakes.calls() == []


def test_land_fixture_needs_three_arguments(fakes):
    result = fakes(LAND, "crew_t3_", str(FIXTURE))

    assert result.returncode == 2
    assert "usage" in result.stderr.lower()


def test_land_fixture_uploads_the_gzipped_file_into_incoming_api(fakes):
    result = fakes(LAND, "crew_t3_", str(FIXTURE), "2026-09-26.jsonl.gz")

    assert result.returncode == 0, result.stderr
    upload_calls = [line for line in fakes.calls() if line.startswith("databricks fs cp")]
    assert len(upload_calls) == 1
    assert "dbfs:/Volumes/workspace/crew_t3_bronze/landing/incoming/api/2026-09-26.jsonl.gz" in upload_calls[0]
    assert "--overwrite" in upload_calls[0]
    assert "--profile openfda" in upload_calls[0]
    assert gzip.decompress(fakes.uploaded.read_bytes()) == FIXTURE.read_bytes()


# The rerun check asks four things before and four after: the file's row count and newest
# _ingested_at, then the row count and newest _ingested_at of every OTHER file's rows.
NAME = "2026-09-26.jsonl.gz"


def test_rerun_check_passes_when_count_is_same_and_timestamp_is_newer(fakes):
    answers = [50, 1000, 2, 500, 50, 2000, 2, 500]

    result = fakes(RERUN, "crew_t3_", str(FIXTURE), NAME, query_answers=answers)

    assert result.returncode == 0, result.stderr
    assert any("bundle run openfda_daily" in line for line in fakes.calls())
    assert any("start_date=2026-12-01" in line for line in fakes.calls())


def test_rerun_check_passes_when_there_are_no_other_files(fakes):
    result = fakes(RERUN, "crew_t3_", str(FIXTURE), NAME, query_answers=[50, 1000, 0, "NULL", 50, 2000, 0, "NULL"])

    assert result.returncode == 0, result.stderr


def test_rerun_check_fails_when_the_file_was_not_read_again(fakes):
    result = fakes(RERUN, "crew_t3_", str(FIXTURE), NAME, query_answers=[50, 1000, 2, 500, 50, 1000, 2, 500])

    assert result.returncode != 0
    assert "_ingested_at" in result.stderr


def test_rerun_check_fails_when_the_count_changed(fakes):
    result = fakes(RERUN, "crew_t3_", str(FIXTURE), NAME, query_answers=[50, 1000, 2, 500, 100, 2000, 2, 500])

    assert result.returncode != 0
    assert "count" in result.stderr.lower()


def test_rerun_check_fails_when_another_files_rows_were_touched(fakes):
    # A writer that overwrote the whole table would reload (or delete) the other file's rows.
    reloaded = [50, 1000, 2, 500, 50, 2000, 2, 1500]
    deleted = [50, 1000, 2, 500, 50, 2000, 0, "NULL"]

    for answers in (reloaded, deleted):
        result = fakes(RERUN, "crew_t3_", str(FIXTURE), NAME, query_answers=answers)
        assert result.returncode != 0
        assert "other files" in result.stderr


def test_rerun_check_fails_before_relanding_when_the_file_is_not_in_bronze(fakes):
    result = fakes(RERUN, "crew_t3_", str(FIXTURE), NAME, query_answers=[0, "NULL", 0, "NULL"])

    assert result.returncode != 0
    assert not any("fs cp" in line for line in fakes.calls())


@pytest.mark.parametrize("name", ["a'b.jsonl.gz", "../x.jsonl.gz", "a/b.jsonl.gz", "plain.jsonl", "x y.jsonl.gz"])
def test_rerun_check_refuses_a_bad_file_name_before_any_sql(fakes, name):
    result = fakes(RERUN, "crew_t3_", str(FIXTURE), name)

    assert result.returncode != 0
    assert fakes.calls() == []  # no query, no upload, no job run


@pytest.mark.parametrize("prefix", ["openfda_", "crew_t3", "", "crew_t3_' OR 1=1 --"])
def test_rerun_check_refuses_a_prefix_it_may_not_touch(fakes, prefix):
    result = fakes(RERUN, prefix, str(FIXTURE), NAME)

    assert result.returncode != 0
    assert "prefix" in result.stderr.lower()
    assert fakes.calls() == []


def test_rerun_check_matches_the_file_name_literally(fakes):
    # In LIKE, "_" matches any character, so a_b.jsonl.gz would also count axb.jsonl.gz.
    fakes(RERUN, "crew_t3_", str(FIXTURE), "a_b.jsonl.gz", query_answers=[0, "NULL", 0, "NULL"])

    queries = [line for line in fakes.calls() if line.startswith("dbsql")]
    assert queries
    assert all("LIKE" not in query.upper() for query in queries)
    assert all("endswith(_source_file, '/incoming/api/a_b.jsonl.gz')" in query for query in queries)


# check_bronze_rescue.sh asks one question per fixture report, in report id order. Each
# answer is "<drug name>|<rescued crewtestfield value>" read from the same stored row.
RESCUE_OK = ["CREWTESTDRUG A|unknown to openFDA", "CREWTESTDRUG C|also unknown"]


def test_rescue_check_passes_when_each_report_keeps_its_drug_and_rescued_field(fakes):
    result = fakes(RESCUE, "crew_t3_", EXTRA_NAME, query_answers=RESCUE_OK)

    assert result.returncode == 0, result.stderr


def test_rescue_check_asks_for_each_report_by_id_in_the_named_file_and_parses_the_rescue(fakes):
    fakes(RESCUE, "crew_t3_", EXTRA_NAME, query_answers=RESCUE_OK)

    queries = [line for line in fakes.calls() if line.startswith("dbsql")]
    assert len(queries) == 2
    for query, report_id in zip(queries, ["99900001", "99900002"], strict=True):
        assert f"safetyreportid = '{report_id}'" in query
        assert f"endswith(_source_file, '/incoming/api/{EXTRA_NAME}')" in query
        assert "get_json_object(_rescued_data, '$.patient.drug[0].crewtestfield')" in query
        assert "patient.drug[0].medicinalproduct" in query


@pytest.mark.parametrize(
    "answers",
    [
        ["CREWTESTDRUG A", "CREWTESTDRUG C|also unknown"],  # nothing rescued for report 1
        ["CREWTESTDRUG A|unknown to openFDA", "CREWTESTDRUG C"],  # nothing rescued for report 2
        ["CREWTESTDRUG A|wrong value", "CREWTESTDRUG C|also unknown"],  # some other rescued value
        ["CREWTESTDRUG X|unknown to openFDA", "CREWTESTDRUG C|also unknown"],  # drug not on that row
        ["NULL", "NULL"],  # the rows are not there
    ],
)
def test_rescue_check_fails_when_the_stored_row_differs(fakes, answers):
    result = fakes(RESCUE, "crew_t3_", EXTRA_NAME, query_answers=answers)

    assert result.returncode != 0
    assert "FAIL" in result.stderr


@pytest.mark.parametrize("args", [("openfda_", EXTRA_NAME), ("crew_t3_", "a'b.jsonl.gz"), ("crew_t3_", "../x.jsonl.gz")])
def test_rescue_check_refuses_bad_input_before_any_sql(fakes, args):
    result = fakes(RESCUE, *args)

    assert result.returncode != 0
    assert fakes.calls() == []
