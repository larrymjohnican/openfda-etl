"""The bundle files say what the spec says: task chains, retries, schedule, emails.

`databricks bundle validate` accepts many valid but wrong configurations (a missing
dependency edge, a schedule that is not paused, an email in dev), so these tests read
the YAML itself. They are offline: no CLI, no workspace.
"""
import itertools
from pathlib import Path

import pytest
import yaml

from lakehouse.config import PROD
from lakehouse.jobs.common import _OPTIONS

ROOT = Path(__file__).parent.parent


def load(relative_path):
    return yaml.safe_load((ROOT / relative_path).read_text())


def job(name):
    """The one job defined in resources/<name>.job.yml."""
    jobs = load(f"resources/{name}.job.yml")["resources"]["jobs"]
    assert list(jobs) == [name]
    return jobs[name]


BUNDLE = load("databricks.yml")
DAILY = job("openfda_daily")
BACKFILL = job("openfda_backfill")
PROBE = job("openfda_probe")

DAILY_TASKS = ["setup", "land_api", "bronze", "silver", "gold", "quality"]
BACKFILL_TASKS = ["setup", "land_bulk", "bronze", "silver", "gold", "quality"]
PIPELINE_JOBS = [("openfda_daily", DAILY, DAILY_TASKS), ("openfda_backfill", BACKFILL, BACKFILL_TASKS)]


def forwarded(options):
    """The task arguments that hand each job parameter to the script."""
    return [f"--{option}={{{{job.parameters.{option}}}}}" for option in options]


# ---- the task chains ------------------------------------------------------------


@pytest.mark.parametrize(("key", "definition", "stages"), PIPELINE_JOBS)
def test_tasks_run_in_the_specified_order(key, definition, stages):
    assert [task["task_key"] for task in definition["tasks"]] == stages


@pytest.mark.parametrize(("key", "definition", "stages"), PIPELINE_JOBS)
def test_each_task_waits_for_the_one_before_it(key, definition, stages):
    depends = {task["task_key"]: task.get("depends_on", []) for task in definition["tasks"]}
    assert depends["setup"] == []
    for before, after in itertools.pairwise(stages):
        assert depends[after] == [{"task_key": before}], f"{after} must depend only on {before}"


@pytest.mark.parametrize(("key", "definition", "stages"), PIPELINE_JOBS)
def test_each_task_runs_its_own_entry_script(key, definition, stages):
    for task in definition["tasks"]:
        script = task["spark_python_task"]["python_file"]
        assert script == f"../lakehouse/jobs/{task['task_key']}.py"
        assert (ROOT / "lakehouse" / "jobs" / f"{task['task_key']}.py").exists()


@pytest.mark.parametrize(("key", "definition", "stages"), PIPELINE_JOBS)
def test_every_task_retries_twice_a_minute_apart(key, definition, stages):
    for task in definition["tasks"]:
        assert task["max_retries"] == 2, task["task_key"]
        assert task["min_retry_interval_millis"] == 60000, task["task_key"]


def test_probe_has_setup_then_probe():
    tasks = PROBE["tasks"]
    assert [task["task_key"] for task in tasks] == ["setup", "probe"]
    assert tasks[1]["depends_on"] == [{"task_key": "setup"}]


# ---- parameters -----------------------------------------------------------------


@pytest.mark.parametrize(("key", "definition", "stages"), PIPELINE_JOBS)
def test_job_declares_every_parameter_the_scripts_read(key, definition, stages):
    assert [p["name"] for p in definition["parameters"]] == _OPTIONS


@pytest.mark.parametrize(("key", "definition", "stages"), PIPELINE_JOBS)
def test_every_task_forwards_every_parameter(key, definition, stages):
    for task in definition["tasks"]:
        assert task["spark_python_task"]["parameters"] == forwarded(_OPTIONS), task["task_key"]


def test_probe_forwards_catalog_and_prefix():
    for task in PROBE["tasks"]:
        assert task["spark_python_task"]["parameters"] == forwarded(["catalog", "schema_prefix"])


@pytest.mark.parametrize(("key", "definition", "stages"), PIPELINE_JOBS)
def test_parameter_defaults_come_from_bundle_variables(key, definition, stages):
    defaults = {p["name"]: p["default"] for p in definition["parameters"]}
    assert defaults["catalog"] == "${var.catalog}"
    assert defaults["schema_prefix"] == "${var.schema_prefix}"
    for name in ("coverage_start", "coverage_end", "min_reports", "max_days_per_run"):
        assert defaults[name] == f"${{var.{name}}}"
    for name in ("start_date", "end_date", "quarter", "parts", "force"):
        assert defaults[name] == ""


# ---- schedule and concurrency ---------------------------------------------------


def test_daily_runs_at_seven_new_york_time_and_follows_the_paused_variable():
    schedule = DAILY["schedule"]
    assert schedule["quartz_cron_expression"] == "0 0 7 * * ?"
    assert schedule["timezone_id"] == "America/New_York"
    assert schedule["pause_status"] == "${var.daily_schedule}"


def test_daily_schedule_is_paused_everywhere_except_prod():
    """Only prod runs on its own. Dev and crew deploys stay paused (prod: see test_ci_workflow)."""
    assert BUNDLE["variables"]["daily_schedule"]["default"] == "PAUSED"
    for name, target in BUNDLE["targets"].items():
        if name != "prod":
            assert target.get("variables", {}).get("daily_schedule", "PAUSED") == "PAUSED"


def test_backfill_has_no_schedule():
    assert "schedule" not in BACKFILL
    assert "trigger" not in BACKFILL


@pytest.mark.parametrize("definition", [DAILY, BACKFILL, PROBE])
def test_only_one_run_at_a_time(definition):
    assert definition["max_concurrent_runs"] == 1


# ---- names, environment and compute ---------------------------------------------


@pytest.mark.parametrize("name", ["openfda_daily", "openfda_backfill", "openfda_probe"])
def test_job_name_starts_with_the_schema_prefix(name):
    assert job(name)["name"] == "${var.schema_prefix}" + name


@pytest.mark.parametrize("definition", [DAILY, BACKFILL, PROBE])
def test_serverless_with_one_shared_environment(definition):
    assert "job_clusters" not in definition
    assert [e["environment_key"] for e in definition["environments"]] == ["default"]
    for task in definition["tasks"]:
        assert task["environment_key"] == "default"
        assert "new_cluster" not in task
        assert "existing_cluster_id" not in task


# ---- targets and emails ---------------------------------------------------------


def test_dev_is_the_default_development_target_and_prod_is_production():
    targets = BUNDLE["targets"]
    assert targets["dev"]["default"] is True
    assert targets["dev"]["mode"] == "development"
    assert targets["prod"]["mode"] == "production"
    assert not targets["prod"].get("default")


def test_no_target_names_a_profile_or_host():
    for target in BUNDLE["targets"].values():
        assert "profile" not in target.get("workspace", {})
        assert "host" not in target.get("workspace", {})
    assert "profile" not in BUNDLE.get("workspace", {})
    assert "host" not in BUNDLE.get("workspace", {})


def test_prod_uses_the_prod_names_from_config():
    prod = BUNDLE["targets"]["prod"]["variables"]
    assert prod["catalog"] == PROD.catalog
    assert prod["schema_prefix"] == PROD.prefix


def test_dev_uses_the_workspace_catalog_and_dev_prefix():
    dev = BUNDLE["targets"]["dev"]["variables"]
    assert dev["catalog"] == "workspace"
    assert dev["schema_prefix"] == "dev_"


def test_failure_email_goes_to_the_deployer_on_both_prod_pipeline_jobs_only():
    prod_jobs = BUNDLE["targets"]["prod"]["resources"]["jobs"]
    assert set(prod_jobs) == {"openfda_daily", "openfda_backfill"}
    for definition in prod_jobs.values():
        assert definition["email_notifications"]["on_failure"] == ["${workspace.current_user.userName}"]


def test_no_email_is_set_in_dev_or_in_the_job_files():
    assert "resources" not in BUNDLE["targets"]["dev"]
    assert "resources" not in BUNDLE
    for definition in (DAILY, BACKFILL, PROBE):
        assert "email_notifications" not in definition
        for task in definition["tasks"]:
            assert "email_notifications" not in task


# ---- variables and sync ---------------------------------------------------------


def test_bundle_variables_and_their_defaults():
    variables = BUNDLE["variables"]
    assert variables["catalog"]["default"] == "workspace"
    assert variables["schema_prefix"]["default"] == "dev_"
    assert variables["coverage_start"]["default"] == "2026-07-01"
    assert variables["coverage_end"]["default"] == "2026-09-30"
    assert variables["min_reports"]["default"] == "100"
    assert variables["max_days_per_run"]["default"] == "14"
    assert variables["warehouse_id"]["lookup"] == {"warehouse": "Serverless Starter Warehouse"}


def test_each_prefix_deploys_to_its_own_root_path():
    assert "${var.schema_prefix}" in BUNDLE["targets"]["dev"]["workspace"]["root_path"]


def test_sync_uploads_only_lakehouse_and_pipeline():
    assert BUNDLE["sync"]["exclude"] == ["/*", "!/lakehouse/", "!/pipeline/"]
    assert "include" not in BUNDLE["sync"]
