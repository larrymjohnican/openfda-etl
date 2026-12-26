#!/usr/bin/env bash
# Prove a re-landed file is read again and replaced, not skipped and not duplicated.
#
#   check_bronze_rerun.sh <prefix> <file.jsonl> <name.jsonl.gz>
#
# 1. Read the file's row count and newest _ingested_at from bronze.drug_events.
# 2. Land the same file again (land_fixture.sh), then run openfda_daily with the empty
#    date 2026-12-01, so land_api lands nothing and only bronze has work to do.
# 3. Exit 0 only if the row count is unchanged AND _ingested_at is newer. An equal count
#    alone could come from a file that was silently skipped.
# It runs the deployed job; it does not deploy.
set -euo pipefail

PYTHON="${OPENFDA_PYTHON:-/home/larryj/.venvs/openfda/bin/python}"
SCRIPTS_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(dirname "$SCRIPTS_DIR")"
EMPTY_DATE="2026-12-01"

if [[ $# -ne 3 ]]; then
  echo "usage: check_bronze_rerun.sh <prefix> <file.jsonl> <name.jsonl.gz>" >&2
  exit 2
fi
prefix="$1"
source_file="$2"
name="$3"

table="$(cd "$REPO_ROOT" && "$PYTHON" -c \
  'import sys; from lakehouse.config import PROD, Names; print(Names(PROD.catalog, sys.argv[1]).table("bronze", "drug_events"))' \
  "$prefix")"
# The file's rows are found by the end of their _source_file path.
file_rows="FROM $table WHERE _source_file LIKE '%/incoming/api/$name'"

scalar() {
  (cd "$REPO_ROOT" && "$PYTHON" -m lakehouse.dbsql "$1" --scalar)
}

fail() {
  echo "FAIL: $1" >&2
  exit 1
}

count_before="$(scalar "SELECT count(*) $file_rows")"
# unix_micros turns the timestamp into an integer, so bash can compare it.
stamp_before="$(scalar "SELECT unix_micros(max(_ingested_at)) $file_rows")"
[[ "$count_before" =~ ^[0-9]+$ && "$count_before" -gt 0 && "$stamp_before" =~ ^[0-9]+$ ]] \
  || fail "$name is not in $table yet (count '$count_before'), so there is nothing to re-read"
echo "before: $count_before rows, _ingested_at $stamp_before"

"$SCRIPTS_DIR/land_fixture.sh" "$prefix" "$source_file" "$name"
"$SCRIPTS_DIR/live_check.sh" run "$prefix" openfda_daily "start_date=$EMPTY_DATE" "end_date=$EMPTY_DATE"

count_after="$(scalar "SELECT count(*) $file_rows")"
stamp_after="$(scalar "SELECT unix_micros(max(_ingested_at)) $file_rows")"
echo "after:  $count_after rows, _ingested_at $stamp_after"

[[ "$count_after" == "$count_before" ]] \
  || fail "row count changed from $count_before to $count_after (rows were duplicated or lost)"
[[ "$stamp_after" =~ ^[0-9]+$ && "$stamp_after" -gt "$stamp_before" ]] \
  || fail "_ingested_at did not get newer, so the re-landed file was not read again"
echo "OK: same row count, newer _ingested_at"
