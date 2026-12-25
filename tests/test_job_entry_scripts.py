"""Entry scripts for stages that are not built yet must succeed and say so."""
import subprocess
import sys
from pathlib import Path

import pytest

JOBS_DIR = Path(__file__).parent.parent / "lakehouse" / "jobs"


@pytest.mark.parametrize("stage", ["land_api", "land_bulk", "bronze", "silver", "gold", "quality"])
def test_stub_prints_nothing_to_do_and_exits_zero(stage):
    # Run it the way Databricks does: as a script, with job parameters on the command line.
    result = subprocess.run(
        [sys.executable, str(JOBS_DIR / f"{stage}.py"), "--catalog=workspace", "--schema_prefix="],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0
    assert result.stdout.strip() == f"{stage}: not built yet, nothing to do"


def test_every_stage_has_an_entry_script():
    stages = {"setup", "probe", "land_api", "land_bulk", "bronze", "silver", "gold", "quality"}
    assert stages <= {path.stem for path in JOBS_DIR.glob("*.py")}
