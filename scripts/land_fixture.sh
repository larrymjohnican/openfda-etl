#!/usr/bin/env bash
# Land a local JSON Lines file in the landing volume, as if land_api had written it.
#
#   land_fixture.sh <prefix> <file.jsonl> <name.jsonl.gz>
#
# The file is gzipped to a temporary file and uploaded to
# <incoming_dir>/api/<name>, replacing any file already there. The upload is one
# `fs cp`, so Auto Loader sees the file complete or not at all.
# Like live_check.sh it accepts only a crew_t<N>_ or dev_ prefix, so it can never write
# into the prod schemas. Auth is the Databricks CLI profile "openfda"
# (override with DATABRICKS_CONFIG_PROFILE); nothing here prints credentials.
set -euo pipefail

PROFILE="${DATABRICKS_CONFIG_PROFILE:-openfda}"
# Python only builds the volume path from lakehouse.config, so any python3 works.
PYTHON="${OPENFDA_PYTHON:-/home/larryj/.venvs/openfda/bin/python}"
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# shellcheck source=scripts/landing_lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/landing_lib.sh"

if [[ $# -ne 3 ]]; then
  echo "usage: land_fixture.sh <prefix> <file.jsonl> <name.jsonl.gz>" >&2
  exit 2
fi
prefix="$1"
source_file="$2"
name="$3"

require_landing_prefix "$prefix"
require_landing_name "$name"
[[ -f "$source_file" ]] || { echo "no such file: $source_file" >&2; exit 2; }

incoming_dir="$(cd "$REPO_ROOT" && "$PYTHON" -c \
  'import sys; from lakehouse.config import PROD, Names; print(Names(PROD.catalog, sys.argv[1]).incoming_dir)' \
  "$prefix")"

tmp_file="$(mktemp)"
trap 'rm -f "$tmp_file"' EXIT
gzip -c "$source_file" > "$tmp_file"

databricks fs mkdir "dbfs:$incoming_dir/api" --profile "$PROFILE"
databricks fs cp "$tmp_file" "dbfs:$incoming_dir/api/$name" --overwrite --profile "$PROFILE"
echo "landed $source_file as $incoming_dir/api/$name"
