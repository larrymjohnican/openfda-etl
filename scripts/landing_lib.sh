#!/usr/bin/env bash
# Rules shared by land_fixture.sh and check_bronze_rerun.sh. Source this file; do not run it.
#
# Both scripts put their arguments into paths and SQL text, so both apply the same checks
# first, before any Databricks call or query.

# Only a crew_t<N>_ or dev_ prefix may be written to or run against, so nothing here can
# ever touch the prod schemas (the same rule as live_check.sh).
require_landing_prefix() {
  if [[ ! "${1:-}" =~ ^(crew_t[0-9a-z]+|dev)_$ ]]; then
    echo "refusing prefix '${1:-}': only crew_t<N>_ or dev_ prefixes are allowed" >&2
    exit 2
  fi
}

# The name becomes part of a path and of a SQL string. Letters, digits and . _ - cannot
# break out of either; no slash, no quote, no space, no "..".
require_landing_name() {
  if [[ ! "${1:-}" =~ ^[A-Za-z0-9._-]+\.jsonl\.gz$ || "${1:-}" == *..* ]]; then
    echo "refusing name '${1:-}': use letters, digits, . _ - and end with .jsonl.gz" >&2
    exit 2
  fi
}
