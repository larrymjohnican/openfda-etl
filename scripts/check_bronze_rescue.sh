#!/usr/bin/env bash
# Prove bronze kept the unknown nested field of tests/fixtures/bronze/extra_field.jsonl.
#
#   check_bronze_rescue.sh <prefix> <name.jsonl.gz>
#
# Run it after landing that fixture as <name> and running openfda_daily. For each of the
# fixture's two reports it reads the stored bronze row (by source file and report id) and
# checks, on that one row, that
#   - the drug name is still readable (patient.drug[0].medicinalproduct), so the report
#     stays usable by silver, and
#   - _rescued_data holds the unknown field crewtestfield, with the value the fixture
#     carries, under patient.drug[0].
# A bare "_rescued_data IS NOT NULL" would also pass if some other field was rescued and
# crewtestfield was lost.
set -euo pipefail

PYTHON="${OPENFDA_PYTHON:-/home/larryj/.venvs/openfda/bin/python}"
SCRIPTS_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(dirname "$SCRIPTS_DIR")"
# shellcheck source=scripts/landing_lib.sh
source "$SCRIPTS_DIR/landing_lib.sh"

if [[ $# -ne 2 ]]; then
  echo "usage: check_bronze_rescue.sh <prefix> <name.jsonl.gz>" >&2
  exit 2
fi
prefix="$1"
name="$2"
require_landing_prefix "$prefix"
require_landing_name "$name"

table="$(cd "$REPO_ROOT" && "$PYTHON" -c \
  'import sys; from lakehouse.config import PROD, Names; print(Names(PROD.catalog, sys.argv[1]).table("bronze", "drug_events"))' \
  "$prefix")"

# report id, then "<drug name>|<rescued value>" as the fixture has them.
expected=(
  "99900001" "CREWTESTDRUG A|unknown to openFDA"
  "99900002" "CREWTESTDRUG C|also unknown"
)

failed=0
for ((i = 0; i < ${#expected[@]}; i += 2)); do
  report_id="${expected[i]}"
  want="${expected[i + 1]}"
  # concat_ws skips a NULL, so a missing rescued value leaves just the drug name.
  got="$(cd "$REPO_ROOT" && "$PYTHON" -m lakehouse.dbsql \
    "SELECT concat_ws('|', patient.drug[0].medicinalproduct, get_json_object(_rescued_data, '\$.patient.drug[0].crewtestfield')) FROM $table WHERE endswith(_source_file, '/incoming/api/$name') AND safetyreportid = '$report_id'" \
    --scalar)"
  if [[ "$got" == "$want" ]]; then
    echo "OK: report $report_id kept '$want'"
  else
    echo "FAIL: report $report_id has '$got' in bronze, expected '$want'" >&2
    failed=1
  fi
done
exit "$failed"
