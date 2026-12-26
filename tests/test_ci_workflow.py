"""The CI workflow validates the bundle on pull requests and deploys prod on merge.

These tests read the YAML itself, offline. GitHub only shows a mistake here (a deploy
that runs on pull requests, a deploy that does not wait for the tests) after it
has already run against the real workspace.
"""
from pathlib import Path

import yaml

ROOT = Path(__file__).parent.parent
WORKFLOW = yaml.safe_load((ROOT / ".github/workflows/ci.yml").read_text())
JOBS = WORKFLOW["jobs"]
BUNDLE = yaml.safe_load((ROOT / "databricks.yml").read_text())


def run_steps(job):
    return [step["run"] for step in job["steps"] if "run" in step]


def uses_steps(job):
    return [step["uses"] for step in job["steps"] if "uses" in step]


def test_the_test_job_keeps_its_required_check_name():
    assert JOBS["test"]["name"] == "lint and test"


def test_the_workflow_still_runs_on_push_and_pull_request():
    # PyYAML reads the bare key `on` as the boolean True.
    triggers = WORKFLOW.get("on", WORKFLOW.get(True))
    assert "push" in triggers
    assert "pull_request" in triggers


# ---- validate on pull requests --------------------------------------------------


def test_bundle_validate_runs_only_on_pull_requests():
    job = JOBS["bundle-validate"]
    assert job["name"] == "bundle validate"
    assert job["if"] == "github.event_name == 'pull_request'"


def test_bundle_validate_uses_the_pinned_cli_and_checks_prod_strictly():
    job = JOBS["bundle-validate"]
    assert "databricks/setup-cli@v1.33.0" in uses_steps(job)
    assert "databricks bundle validate --strict -t prod" in run_steps(job)


# ---- deploy on merge ------------------------------------------------------------


def test_deploy_runs_only_on_pushes_to_master():
    job = JOBS["deploy"]
    assert job["name"] == "deploy to Databricks"
    assert job["if"] == "github.event_name == 'push' && github.ref == 'refs/heads/master'"


def test_deploy_waits_for_the_tests():
    assert JOBS["deploy"]["needs"] == "test"


def test_deploys_queue_instead_of_cancelling_each_other():
    assert JOBS["deploy"]["concurrency"] == {
        "group": "databricks-prod",
        "cancel-in-progress": False,
    }


def test_deploy_uses_the_pinned_cli_and_deploys_prod():
    job = JOBS["deploy"]
    assert "databricks/setup-cli@v1.33.0" in uses_steps(job)
    assert "databricks bundle deploy -t prod" in run_steps(job)


def test_deploy_checks_out_the_code():
    assert "actions/checkout@v4" in uses_steps(JOBS["deploy"])
    assert "actions/checkout@v4" in uses_steps(JOBS["bundle-validate"])


# ---- credentials ----------------------------------------------------------------


def test_both_databricks_jobs_get_host_and_token_from_secrets():
    for name in ("bundle-validate", "deploy"):
        assert JOBS[name]["env"] == {
            "DATABRICKS_HOST": "${{ secrets.DATABRICKS_HOST }}",
            "DATABRICKS_TOKEN": "${{ secrets.DATABRICKS_TOKEN }}",
        }


def test_the_test_job_gets_no_databricks_credentials():
    assert "env" not in JOBS["test"]


# ---- prod stays unpaused --------------------------------------------------------


def test_prod_unpauses_the_daily_schedule_so_deploys_do_not_pause_it():
    assert BUNDLE["targets"]["prod"]["variables"]["daily_schedule"] == "UNPAUSED"
