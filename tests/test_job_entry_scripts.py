"""Every stage of the daily job has an entry script."""
from pathlib import Path

JOBS_DIR = Path(__file__).parent.parent / "lakehouse" / "jobs"


def test_every_stage_has_an_entry_script():
    stages = {"setup", "probe", "land_api", "land_bulk", "bronze", "silver", "gold", "quality"}
    assert stages <= {path.stem for path in JOBS_DIR.glob("*.py")}
