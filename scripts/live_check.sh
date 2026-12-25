#!/usr/bin/env bash
# Deploy and run the committed bundle on Databricks under a private schema prefix.
#
#   live_check.sh validate <dev|prod> [extra bundle args]
#   live_check.sh deploy <prefix>
#   live_check.sh run <prefix> <job_key> [name=value ...]
#   live_check.sh reset <prefix>
#
# Every command works on a temporary export of `git archive HEAD`, never on the
# working tree, so only committed code is tested and the worktree never changes.
# Deploy and run are separate commands so each gets its own time limit.
# Auth is the Databricks CLI profile "openfda" (override with DATABRICKS_CONFIG_PROFILE).
# Nothing here prints credentials, and nothing here ever deploys or runs -t prod.
set -euo pipefail

PROFILE="${DATABRICKS_CONFIG_PROFILE:-openfda}"
CATALOG="workspace"
# Job parameters a run may set. catalog and schema_prefix are deliberately missing.
ALLOWED_PARAMS="start_date end_date quarter parts force coverage_start coverage_end min_reports max_days_per_run"

usage() {
  echo "usage: live_check.sh validate <dev|prod> [bundle args]" >&2
  echo "       live_check.sh deploy <prefix>" >&2
  echo "       live_check.sh run <prefix> <job_key> [name=value ...]" >&2
  echo "       live_check.sh reset <prefix>" >&2
  exit 2
}

# deploy and run may use a crew prefix (crew_t1_, crew_t1b_) or the dev prefix.
require_deploy_prefix() {
  if [[ ! "${1:-}" =~ ^(crew_t[0-9a-z]+|dev)_$ ]]; then
    echo "refusing prefix '${1:-}': deploy and run accept only crew_t<N>_ or dev_ prefixes" >&2
    exit 2
  fi
}

# reset deletes schemas, so it accepts crew prefixes only.
require_reset_prefix() {
  if [[ ! "${1:-}" =~ ^crew_t[0-9a-z]+_$ ]]; then
    echo "refusing prefix '${1:-}': reset accepts only crew_t<N>_ prefixes" >&2
    exit 2
  fi
}

# Export the committed tree into a fresh temp folder and cd into it.
export_committed_tree() {
  local repo_root
  repo_root="$(git -C "$(dirname "${BASH_SOURCE[0]}")" rev-parse --show-toplevel)"
  EXPORT_DIR="$(mktemp -d)"
  trap 'rm -rf "$EXPORT_DIR"' EXIT
  git -C "$repo_root" archive HEAD | tar -x -C "$EXPORT_DIR"
  cd "$EXPORT_DIR"
}

command="${1:-}"
[[ -n "$command" ]] || usage
shift

case "$command" in
  validate)
    target="${1:-}"
    if [[ "$target" != "dev" && "$target" != "prod" ]]; then
      echo "unknown target '$target'" >&2
      usage
    fi
    shift
    export_committed_tree
    databricks bundle validate -t "$target" --profile "$PROFILE" "$@"
    ;;

  deploy)
    prefix="${1:-}"
    require_deploy_prefix "$prefix"
    export_committed_tree
    databricks bundle deploy -t dev --var "schema_prefix=$prefix" --profile "$PROFILE" --auto-approve
    ;;

  run)
    prefix="${1:-}"
    job_key="${2:-}"
    require_deploy_prefix "$prefix"
    [[ "$job_key" =~ ^[a-z_]+$ ]] || usage
    shift 2
    # Job parameters come as name=value words. Only the names in ALLOWED_PARAMS may be
    # set: catalog and schema_prefix belong to the deployment, so a run can never be
    # pointed at another prefix or catalog (such as the prod schemas).
    # bundle run wants one comma-separated list read as CSV, so each pair is wrapped in
    # quotes (with inner quotes doubled). That keeps a value like parts=3,18 whole.
    params=""
    for pair in "$@"; do
      [[ "$pair" == *=* ]] || { echo "parameter '$pair' is not name=value" >&2; exit 2; }
      name="${pair%%=*}"
      if [[ " $ALLOWED_PARAMS " != *" $name "* ]]; then
        echo "parameter '$name' may not be set by a run (allowed: $ALLOWED_PARAMS)" >&2
        exit 2
      fi
      escaped="${pair//\"/\"\"}"
      params="${params:+$params,}\"$escaped\""
    done
    export_committed_tree
    run_args=(bundle run "$job_key" -t dev --var "schema_prefix=$prefix" --profile "$PROFILE")
    if [[ -n "$params" ]]; then
      run_args+=(--params "$params")
    fi
    # bundle run waits for the run and exits non-zero unless it succeeds.
    databricks "${run_args[@]}"
    ;;

  reset)
    prefix="${1:-}"
    require_reset_prefix "$prefix"
    export_committed_tree
    for layer in bronze silver gold; do
      schema="${CATALOG}.${prefix}${layer}"
      if output="$(databricks schemas delete "$schema" --force --profile "$PROFILE" 2>&1)"; then
        echo "deleted $schema"
      elif grep -qiE "does not exist|SCHEMA_DOES_NOT_EXIST|NOT_FOUND" <<<"$output"; then
        echo "$schema was not there"
      else
        echo "$output" >&2
        exit 1
      fi
    done
    ;;

  *)
    usage
    ;;
esac
