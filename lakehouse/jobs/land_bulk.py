"""Job task land_bulk: turn a quarter's bulk zip files into JSON Lines in the landing volume.

Each part is a zip holding one JSON document. Spark cannot read zip, so the job
downloads a part, streams its reports out with ijson, and writes one gzip JSON Lines
file per part. A part whose file already exists is skipped unless force=true.

Entry scripts run as plain files, so the bundle root goes on the path first (see setup.py).
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(sys.argv[0]).resolve().parents[2]))

import os
import re

from lakehouse import bulk, landing
from lakehouse.jobs.common import names_from_args, parse_job_args, run_entry

DEFAULT_QUARTER = "2026q3"
_QUARTER = re.compile(r"^\d{4}q[1-4]$")


def main(argv: list[str]) -> None:
    """Land the parts asked for, then report what was written."""
    args = parse_job_args(argv)
    names = names_from_args(args)
    quarter = args.quarter or DEFAULT_QUARTER
    if not _QUARTER.match(quarter):
        raise ValueError(f"quarter must look like 2026q3, not {quarter!r}")
    force = args.force.strip().lower() == "true"

    parts = bulk.quarter_parts(bulk.fetch_download_index(), quarter)
    if not parts:
        raise ValueError(f"openFDA lists no files for quarter {quarter}")
    # Choosing the parts can fail (an unknown number), so do it before any download.
    parts = bulk.select_parts(parts, args.parts)

    tmp_dir = f"{names.landing_dir}/tmp"
    for part in parts:
        path = bulk.bulk_file_path(names, quarter, part["name"])
        if os.path.exists(path) and not force:
            print(f"land_bulk: {part['name']} is already landed, skipping (force=true to redo)")
            continue
        reports = bulk.iter_reports(bulk.fetch_zip(part["url"]))
        # The count is checked before the file is moved into incoming/, so a short
        # file is never visible to Auto Loader and never mistaken for a landed part.
        written = landing.write_jsonl_gz(
            reports, path, tmp_dir, check=lambda count, part=part: bulk.verify_count(part, count)
        )
        print(f"land_bulk: {part['name']} wrote {written} reports to {path}")


if __name__ == "__main__":
    run_entry(main, sys.argv[1:])
