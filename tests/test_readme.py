"""README: the lakehouse section is there, in order, and every claim in it can be checked.

These tests read README.md and the files it points at. They need no network, no Spark and
no Databricks.
"""
import re
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent
README = (ROOT / "README.md").read_text(encoding="utf-8")

SECTION_START = "## Databricks lakehouse"
AFTER_AIRFLOW = "## Orchestration with Airflow"
SECTION_END = "## Project structure"

# The "###" parts of the new section, in the order the plan asks for them.
SUBSECTIONS = [
    "### How it fits together",
    "### Run it",
    "### Design decisions",
    "### Free Edition notes",
    "### Reconciliation result",
    "### Dashboard",
    "### Limits",
]


def section() -> str:
    """The text from '## Databricks lakehouse' up to '## Project structure'."""
    start = README.index(SECTION_START)
    return README[start : README.index(SECTION_END, start)]


def test_the_lakehouse_section_sits_between_airflow_and_project_structure():
    assert README.index(AFTER_AIRFLOW) < README.index(SECTION_START) < README.index(SECTION_END)


def test_the_lakehouse_section_has_its_parts_in_order():
    text = section()
    positions = [text.index(heading) for heading in SUBSECTIONS]
    assert positions == sorted(positions)


def test_the_readme_has_no_em_dashes():
    assert "\N{EM DASH}" not in README


def test_the_readme_shows_no_home_path_email_or_workspace_address():
    assert "/home/" not in README
    assert "/Users/" not in README
    assert not re.search(r"[\w.+-]+@[\w-]+\.[\w.]+", README), "an email address"
    assert "cloud.databricks.com" not in README
    assert "dapi" not in README, "looks like a Databricks token"


def test_the_diagram_shows_both_paths_and_the_reconciliation():
    block = re.search(r"```mermaid\n(.*?)```", section(), re.DOTALL)
    assert block, "no mermaid block in the lakehouse section"
    diagram = block.group(1)
    for word in ["openFDA API", "bulk", "landing", "bronze", "silver", "gold", "dashboard",
                 "Airflow", "SQL Server", "reconcil"]:
        assert word.lower() in diagram.lower(), f"the diagram never says {word!r}"


def test_the_screenshot_is_in_the_repo_and_the_readme_shows_it():
    assert "docs/images/dashboard.png" in section()
    assert (ROOT / "docs" / "images" / "dashboard.png").is_file()


def test_every_repo_path_the_section_names_exists():
    paths = [
        token
        for token in re.findall(r"`([^`\s]+)`", section())
        if re.fullmatch(r"[\w./-]+\.(py|yml|md|sh|sql|json|png|csv)", token)
        or re.fullmatch(r"[\w-]+/[\w./-]*", token)
    ]
    assert paths, "the section names no files"
    # airflow/.env holds secrets and is gitignored, so it is never in a checkout.
    missing = [path for path in paths if path != "airflow/.env" and not (ROOT / path).exists()]
    assert not missing, f"the section names files that are not in the repo: {missing}"


def test_every_markdown_link_to_a_repo_file_points_at_a_real_file():
    links = re.findall(r"\]\((?!https?://|#)([^)#]+)", README)
    missing = [link for link in links if not (ROOT / link).exists()]
    assert not missing, missing


def test_every_python_module_the_section_runs_exists():
    modules = re.findall(r"python -m ([\w.]+)", section())
    assert "lakehouse.reconcile" in modules
    for module in modules:
        assert (ROOT / (module.replace(".", "/") + ".py")).is_file(), module


def jobs() -> dict:
    """Every job in resources/, by its key."""
    found = {}
    for path in (ROOT / "resources").glob("*.job.yml"):
        found.update(yaml.safe_load(path.read_text())["resources"]["jobs"])
    return found


def test_the_jobs_the_section_runs_exist_and_the_parameters_it_sets_are_theirs():
    text = section()
    runs = re.findall(r"bundle run (\w+)([^\n]*)", text)
    assert {key for key, _ in runs} >= {"openfda_daily", "openfda_backfill"}
    for key, rest in runs:
        declared = {parameter["name"] for parameter in jobs()[key]["parameters"]}
        for name in re.findall(r"(\w+)=", rest):
            assert name in declared, f"{key} has no parameter {name!r}"


def test_the_bundle_variables_the_section_names_exist():
    variables = yaml.safe_load((ROOT / "databricks.yml").read_text())["variables"]
    named = re.findall(r"`(coverage_start|coverage_end|min_reports|max_days_per_run|daily_schedule)`", section())
    assert {"coverage_start", "coverage_end", "min_reports"} <= set(named)
    for name in named:
        assert name in variables, name


def test_every_deploy_command_names_the_profile_or_ci_not_a_secret():
    code = "\n".join(re.findall(r"```bash\n(.*?)```", section(), re.DOTALL))
    commands = re.findall(r"^databricks bundle (?:deploy|run)[^\n]*", code, re.MULTILINE)
    assert len(commands) >= 5, "the run steps lost their bundle commands"
    for command in commands:
        assert "--profile openfda" in command, command
        assert "token" not in command.lower()


def reconciliation_rows() -> list[list[str]]:
    """The data rows of the reconciliation table, as lists of cells."""
    rows = []
    for line in section().splitlines():
        if re.match(r"\| \d{4}-\d{2}-\d{2} \|", line):
            rows.append([cell.strip() for cell in line.strip("|").split("|")])
    return rows


def test_the_reconciliation_table_has_the_six_shared_dates_and_every_one_matches():
    rows = reconciliation_rows()
    assert [row[0] for row in rows] == [
        "2026-09-24", "2026-09-25", "2026-09-26", "2026-09-27", "2026-09-28", "2026-09-29",
    ]
    for row in rows:
        assert row[1] == row[2] and row[3] == row[4] and row[5] == row[6], row
        assert row[7] == "yes", row


def test_the_reconciliation_result_says_when_it_was_run():
    text = section()
    result = text[text.index("### Reconciliation result") : text.index("### Dashboard")]
    assert re.search(r"\b2026-12-\d\d\b", result.split("| date |")[0])


def test_the_limits_are_stated_plainly():
    text = section()
    limits = text[text.index("### Limits") :].lower()
    assert "one quarter" in limits
    assert "causation" in limits
    assert "quota" in limits


def test_the_design_decisions_cover_the_five_the_plan_lists():
    text = section()
    decisions = text[text.index("### Design decisions") : text.index("### Free Edition notes")].lower()
    for phrase in ["per-file replace", "merge", "coverage window", "data quality", "ci"]:
        assert phrase in decisions, phrase


def test_the_rest_of_the_readme_was_updated_for_the_lakehouse():
    tail = README[README.index(SECTION_END) :]
    assert "lakehouse/" in tail
    assert "databricks.yml" in tail
    assert "Databricks" in tail[tail.index("## Tech stack") :]
    assert "lakehouse" in tail[tail.index("## Possible extensions") :].lower() or (
        "Databricks" in tail[tail.index("## Possible extensions") :]
    )


def test_a_rerun_is_not_promised_to_keep_counts_when_the_source_changes():
    text = section()
    run_it = text[text.index("### Run it") : text.index("### Design decisions")]
    assert "changes no counts" not in run_it
    # Reruns refetch from openFDA, which can revise a report, and silver replaces its children.
    assert "revised" in run_it
    assert "unchanged" in run_it


def test_the_drug_name_limit_describes_the_active_substance_rule():
    text = section()
    limits = text[text.index("### Limits") :]
    assert "active substance" in limits
    assert "product name" in limits


def test_the_deploy_step_says_the_prefix_goes_on_schema_names_and_shows_a_real_prod_name():
    from lakehouse.config import PROD

    text = section()
    run_it = text[text.index("### Run it") : text.index("### Design decisions")]
    assert "prefixes the schema names" in run_it
    assert "tables get the" not in run_it
    assert PROD.table("silver", "adverse_events") in run_it


def test_the_reconciliation_step_lists_the_odbc_driver_it_needs_on_the_host():
    text = section()
    run_it = text[text.index("### Run it") : text.index("### Design decisions")]
    assert "ODBC Driver 18 for SQL Server" in run_it
