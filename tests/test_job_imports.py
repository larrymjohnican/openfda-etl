"""Entry scripts must find `lakehouse` the way Databricks serverless starts them.

Serverless reads the script and runs it with exec(), so `__file__` does not exist.
It does set sys.argv[0] to the script's full path. These tests start a script the
same way, from an unrelated folder, and expect it to get as far as the code's own
error (a bad catalog name) rather than "No module named lakehouse".
"""
import subprocess
import sys
from pathlib import Path

import pytest

JOBS_DIR = Path(__file__).parent.parent / "lakehouse" / "jobs"

# Run argv[1] the way serverless does: compile the file's text and exec it.
EXEC_LAUNCHER = (
    "import sys; f = sys.argv[1]; sys.argv = sys.argv[1:]; "
    "exec(compile(open(f, 'rb').read(), f, 'exec'))"
)


@pytest.mark.parametrize("script", ["setup", "probe", "land_api", "land_bulk", "bronze", "silver", "gold", "quality"])
def test_script_imports_lakehouse_when_run_with_exec(script, tmp_path):
    result = subprocess.run(
        [sys.executable, "-c", EXEC_LAUNCHER, str(JOBS_DIR / f"{script}.py"), "--catalog=Bad Name"],
        capture_output=True,
        text=True,
        check=False,
        cwd=tmp_path,
    )
    assert result.returncode != 0
    assert "bad catalog name" in result.stderr
    assert "No module named" not in result.stderr
