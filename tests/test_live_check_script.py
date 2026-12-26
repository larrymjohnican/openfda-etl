"""live_check.sh must refuse prefixes it may not touch before it calls Databricks.

Every test runs the script with a fake `databricks` first on PATH (the fake_cli fixture),
never the real CLI. If a guard in the script ever regresses, the test fails by finding a
call in the fake's log; it cannot delete or deploy anything.
"""
import csv
import os
import subprocess
from pathlib import Path

import pytest

SCRIPT = Path(__file__).parent.parent / "scripts" / "live_check.sh"


def test_script_is_executable():
    assert SCRIPT.stat().st_mode & 0o111


@pytest.mark.parametrize(
    "command",
    [
        ["deploy", "prod_"],
        ["deploy", "crew_t1"],  # no trailing underscore
        ["deploy", ""],
        ["deploy", "openfda_"],
        ["deploy", "crew_t1_; rm -rf /"],
        ["run", "other_", "openfda_probe"],
        ["reset", "dev_"],  # reset never touches the dev prefix
        ["reset", "openfda_"],
        ["reset", ""],
        ["reset", "crew_t_"],
    ],
)
def test_bad_prefix_is_refused(fake_cli, command):
    result = fake_cli(*command)
    assert result.returncode != 0
    assert "prefix" in result.stderr.lower()
    assert fake_cli.calls() == []  # refused before any Databricks call


@pytest.fixture
def fake_cli(tmp_path):
    """Put a fake `databricks` first on PATH. It logs how it was called and succeeds.

    The log has one line per call: the working folder, whether that folder holds
    databricks.yml, then one line per argument.
    """
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    log = tmp_path / "calls.log"
    fake = bin_dir / "databricks"
    fake.write_text(
        "#!/usr/bin/env bash\n"
        f'echo "CALL cwd=$PWD has_bundle=$(test -f databricks.yml && echo yes || echo no)" >> "{log}"\n'
        f'for arg in "$@"; do echo "ARG $arg" >> "{log}"; done\n'
    )
    fake.chmod(0o755)
    env = {**os.environ, "PATH": f"{bin_dir}:{os.environ['PATH']}"}

    def run(*args, cwd=None):
        return subprocess.run(
            ["bash", str(SCRIPT), *args],
            capture_output=True,
            text=True,
            check=False,
            timeout=30,
            env=env,
            cwd=cwd,
        )

    run.calls = lambda: log.read_text().splitlines() if log.exists() else []
    return run


def params_argument(calls):
    """The value given to --params, as the CLI would split it (CSV fields)."""
    value = calls[calls.index("ARG --params") + 1].removeprefix("ARG ")
    return next(csv.reader([value]))


@pytest.mark.parametrize(
    "override",
    [
        "schema_prefix=openfda_",
        "catalog=openfda",
        "unknown_name=1",
        "parts",  # not name=value
    ],
)
def test_run_refuses_parameters_that_could_redirect_the_job(fake_cli, override):
    result = fake_cli("run", "crew_t1_", "openfda_probe", override)
    assert result.returncode != 0
    assert fake_cli.calls() == []  # refused before any Databricks call


def test_run_cannot_smuggle_a_second_field_inside_a_value(fake_cli):
    result = fake_cli("run", "crew_t1_", "openfda_probe", "quarter=2026q3,schema_prefix=openfda_")
    assert result.returncode == 0
    # The whole text stays one value: the CLI sees one field, quarter.
    assert params_argument(fake_cli.calls()) == ["quarter=2026q3,schema_prefix=openfda_"]


def test_run_passes_a_multi_part_value_next_to_another_parameter(fake_cli):
    result = fake_cli("run", "crew_t1_", "openfda_backfill", "quarter=2026q3", "parts=3,18")
    assert result.returncode == 0
    assert params_argument(fake_cli.calls()) == ["quarter=2026q3", "parts=3,18"]


def test_run_without_parameters_passes_no_params_flag(fake_cli):
    assert fake_cli("run", "crew_t1_", "openfda_probe").returncode == 0
    assert "ARG --params" not in fake_cli.calls()


def test_run_uses_the_prefix_for_the_deployment_only(fake_cli):
    fake_cli("run", "crew_t1_", "openfda_probe", "quarter=2026q3")
    calls = fake_cli.calls()
    assert "ARG schema_prefix=crew_t1_" in calls
    assert "ARG -t" in calls
    assert calls[calls.index("ARG -t") + 1] == "ARG dev"


def test_reset_runs_in_an_export_of_head_not_the_callers_folder(fake_cli, tmp_path):
    caller = tmp_path / "caller"
    caller.mkdir()
    result = fake_cli("reset", "crew_t1_", cwd=caller)
    assert result.returncode == 0
    calls = fake_cli.calls()
    cwd_lines = [line for line in calls if line.startswith("CALL")]
    assert len(cwd_lines) == 3  # one schema delete per layer
    for line in cwd_lines:
        assert f"cwd={caller}" not in line
        assert "has_bundle=yes" in line


def test_unknown_command_is_refused(fake_cli):
    result = fake_cli("destroy", "crew_t1_")
    assert result.returncode != 0
    assert "usage" in result.stderr.lower()
    assert fake_cli.calls() == []


def test_validate_refuses_unknown_target(fake_cli):
    result = fake_cli("validate", "staging")
    assert result.returncode != 0
    assert "usage" in result.stderr.lower() or "target" in result.stderr.lower()
    assert fake_cli.calls() == []


def test_deploy_only_ever_targets_dev(fake_cli):
    assert fake_cli("deploy", "crew_t1_").returncode == 0
    calls = fake_cli.calls()
    assert calls[calls.index("ARG -t") + 1] == "ARG dev"
    assert "ARG prod" not in calls
