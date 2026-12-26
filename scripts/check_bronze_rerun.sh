#!/usr/bin/env bash
# Prove a re-landed file is read again and replaced, not skipped and not duplicated,
# and that no other file's rows were touched.
#
#   check_bronze_rerun.sh <prefix> <file.jsonl> <name.jsonl.gz>
#
# 1. Read the file's row count and newest _ingested_at from bronze.drug_events, and the
#    same two numbers for every other file's rows.
# 2. Land the same file again (land_fixture.sh), then run openfda_daily with the empty
#    date 2026-12-01, so land_api lands nothing and only bronze has work to do.
# 3. Exit 0 only if the file's row count is unchanged AND its _ingested_at is newer (an
#    equal count alone could come from a file that was silently skipped), AND the other
#    files' rows are exactly as they were (a writer that replaced the whole table would
#    reload or delete them).
# It runs the deployed job; it does not deploy.
set -euo pipefail

PYTHON="${OPENFDA_PYTHON:-/home/larryj/.venvs/openfda/bin/python}"
SCRIPTS_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(dirname "$SCRIPTS_DIR")"
EMPTY_DATE="2026-12-01"
# shellcheck source=scripts/landing_lib.sh
source "$SCRIPTS_DIR/landing_lib.sh"

if [[ $# -ne 3 ]]; then
  echo "usage: check_bronze_rerun.sh <prefix> <file.jsonl> <name.jsonl.gz>" >&2
  exit 2
fi
prefix="$1"
source_file="$2"
name="$3"

# The prefix and name go into a table name and a SQL string, so they are checked first,
# before the first query.
require_landing_prefix "$prefix"
require_landing_name "$name"

table="$(cd "$REPO_ROOT" && "$PYTHON" -c \
  'import sys; from lakehouse.config import PROD, Names; print(Names(PROD.catalog, sys.argv[1]).table("bronze", "drug_events"))' \
  "$prefix")"
# endswith compares the end of the path literally. LIKE would treat "_" in a name as
# "any character" and count a different file's rows.
is_this_file="endswith(_source_file, '/incoming/api/$name')"

scalar() {
  (cd "$REPO_ROOT" && "$PYTHON" -m lakehouse.dbsql "$1" --scalar)
}

fail() {
  echo "FAIL: $1" >&2
  exit 1
}

# unix_micros turns the timestamp into an integer, so bash can compare it.
count_before="$(scalar "SELECT count(*) FROM $table WHERE $is_this_file")"
stamp_before="$(scalar "SELECT unix_micros(max(_ingested_at)) FROM $table WHERE $is_this_file")"
others_count_before="$(scalar "SELECT count(*) FROM $table WHERE NOT $is_this_file")"
others_stamp_before="$(scalar "SELECT unix_micros(max(_ingested_at)) FROM $table WHERE NOT $is_this_file")"
[[ "$count_before" =~ ^[0-9]+$ && "$count_before" -gt 0 && "$stamp_before" =~ ^[0-9]+$ ]] \
  || fail "$name is not in $table yet (count '$count_before'), so there is nothing to re-read"
echo "before: $count_before rows, _ingested_at $stamp_before; other files: $others_count_before rows, newest $others_stamp_before"

"$SCRIPTS_DIR/land_fixture.sh" "$prefix" "$source_file" "$name"
"$SCRIPTS_DIR/live_check.sh" run "$prefix" openfda_daily "start_date=$EMPTY_DATE" "end_date=$EMPTY_DATE"

count_after="$(scalar "SELECT count(*) FROM $table WHERE $is_this_file")"
stamp_after="$(scalar "SELECT unix_micros(max(_ingested_at)) FROM $table WHERE $is_this_file")"
others_count_after="$(scalar "SELECT count(*) FROM $table WHERE NOT $is_this_file")"
others_stamp_after="$(scalar "SELECT unix_micros(max(_ingested_at)) FROM $table WHERE NOT $is_this_file")"
echo "after:  $count_after rows, _ingested_at $stamp_after; other files: $others_count_after rows, newest $others_stamp_after"

[[ "$count_after" == "$count_before" ]] \
  || fail "row count changed from $count_before to $count_after (rows were duplicated or lost)"
[[ "$stamp_after" =~ ^[0-9]+$ && "$stamp_after" -gt "$stamp_before" ]] \
  || fail "_ingested_at did not get newer, so the re-landed file was not read again"
[[ "$others_count_after" == "$others_count_before" && "$others_stamp_after" == "$others_stamp_before" ]] \
  || fail "rows of other files changed (count $others_count_before -> $others_count_after, newest _ingested_at $others_stamp_before -> $others_stamp_after)"
echo "OK: same row count, newer _ingested_at, other files untouched"
