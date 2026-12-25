"""live_check.sh must refuse prefixes it may not touch before it calls Databricks.

These cases all fail at the prefix check, so no test here reaches the network.
"""
import subprocess
from pathlib import Path

import pytest

SCRIPT = Path(__file__).parent.parent / "scripts" / "live_check.sh"


def run_script(*args):
    return subprocess.run(
        ["bash", str(SCRIPT), *args], capture_output=True, text=True, check=False, timeout=30
    )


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
def test_bad_prefix_is_refused(command):
    result = run_script(*command)
    assert result.returncode != 0
    assert "prefix" in result.stderr.lower()


def test_unknown_command_is_refused():
    result = run_script("destroy", "crew_t1_")
    assert result.returncode != 0
    assert "usage" in result.stderr.lower()


def test_validate_refuses_unknown_target():
    result = run_script("validate", "staging")
    assert result.returncode != 0
    assert "usage" in result.stderr.lower() or "target" in result.stderr.lower()
