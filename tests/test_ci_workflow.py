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
    assert "actions/checkout@v5" in uses_steps(JOBS["deploy"])
    assert "actions/checkout@v5" in uses_steps(JOBS["bundle-validate"])


# GitHub is retiring Node.js 20 on its runners. These are the first versions of each
# action that run on Node.js 24; anything older only works while GitHub forces it.
NODE24_ACTIONS = {
    "actions/checkout": "v5",
    "actions/setup-java": "v5",
    "actions/setup-python": "v6",
}


def test_github_actions_are_on_their_node24_versions():
    for name, job in JOBS.items():
        for uses in uses_steps(job):
            action, _, version = uses.partition("@")
            if action in NODE24_ACTIONS:
                assert version == NODE24_ACTIONS[action], f"{name}: {uses}"


def test_the_test_job_sets_up_java_and_python_on_node24_versions():
    steps = uses_steps(JOBS["test"])
    assert "actions/checkout@v5" in steps
    assert "actions/setup-java@v5" in steps
    assert "actions/setup-python@v6" in steps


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
