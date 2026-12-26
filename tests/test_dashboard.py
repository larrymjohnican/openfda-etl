"""The AI/BI dashboard file and its bundle resource say what spec 6.9 says.

These tests are offline: they read the dashboard JSON and the bundle YAML, and run
the check script's logic with a fake query function. Nothing here calls Databricks.
"""
import json
from pathlib import Path

import pytest
import yaml

from lakehouse import dashboard, quality
from lakehouse.config import Names

ROOT = Path(__file__).parent.parent
DASHBOARD_FILE = ROOT / "src" / "dashboards" / "openfda.lvdash.json"
GOLD_TABLES = {quality.DRUG_REACTION, quality.SERIOUS_OUTCOMES, quality.WEEKLY}


@pytest.fixture(scope="module")
def spec():
    return json.loads(DASHBOARD_FILE.read_text())


def widgets(spec):
    return [item["widget"] for page in spec["pages"] for item in page["layout"]]


def charts(spec):
    """The widgets that read a dataset (text widgets have no queries)."""
    return [w for w in widgets(spec) if "queries" in w]


# ---- the file and its datasets ---------------------------------------------------


def test_the_json_parses_and_has_datasets_and_pages(spec):
    assert spec["datasets"]
    assert spec["pages"]


def test_every_dataset_query_reads_only_gold_tables(spec):
    for name, sql in dashboard.dataset_queries(spec):
        tables = dashboard.tables_read(sql)
        assert tables, f"{name} reads no table"
        assert set(tables) <= GOLD_TABLES, f"{name} reads {set(tables) - GOLD_TABLES}"


def test_no_dataset_hardcodes_a_catalog_or_schema(spec):
    # Bare table names: the bundle's dataset_catalog and dataset_schema supply the rest,
    # so one file serves every prefix.
    for name, sql in dashboard.dataset_queries(spec):
        assert all("." not in table for table in dashboard.tables_read(sql)), name
        for word in ("workspace", "openfda_", "dev_", "crew_", "gold."):
            assert word not in sql, f"{name} mentions {word}"


def test_the_weekly_dataset_selects_is_full_week(spec):
    weekly = [sql for _, sql in dashboard.dataset_queries(spec) if quality.WEEKLY in dashboard.tables_read(sql)]
    assert weekly
    assert all("is_full_week" in sql for sql in weekly)


def test_every_widget_reads_a_dataset_that_exists(spec):
    names = {d["name"] for d in spec["datasets"]}
    for widget in charts(spec):
        for query in widget["queries"]:
            assert query["query"]["datasetName"] in names, widget["name"]


def test_every_chart_field_is_bound_by_the_same_name(spec):
    # A name mismatch shows "no selected fields to visualize" in the UI, and nothing else
    # catches it, so check each encoding against the widget's query fields.
    for widget in charts(spec):
        selected = {f["name"] for q in widget["queries"] for f in q["query"].get("fields", [])}
        encodings = widget["spec"]["encodings"]
        used = set()
        for value in encodings.values():
            entries = value if isinstance(value, list) else [value]
            for entry in entries:
                if "fieldName" in entry:
                    used.add(entry["fieldName"])
                for field in entry.get("fields", []):
                    used.add(field["fieldName"])
        assert used <= selected, f"{widget['name']}: {used - selected}"


def test_the_four_views_are_four_pages(spec):
    assert [p["displayName"] for p in spec["pages"]] == [
        "Top suspect drugs",
        "Reactions by drug",
        "Weekly trend",
        "Serious outcomes",
    ]
    assert all(p["pageType"] == "PAGE_TYPE_CANVAS" and p["layoutVersion"] == "GRID_V1" for p in spec["pages"])


def test_reactions_page_has_a_drug_filter(spec):
    page = spec["pages"][1]
    types = [item["widget"]["spec"]["widgetType"] for item in page["layout"] if "spec" in item["widget"]]
    assert "filter-single-select" in types


def test_weekly_page_labels_partial_weeks(spec):
    weekly_ds = next(n for n, sql in dashboard.dataset_queries(spec) if quality.WEEKLY in dashboard.tables_read(sql))
    sql = dict(dashboard.dataset_queries(spec))[weekly_ds]
    assert "partial" in sql


def test_serious_outcomes_page_shows_the_minimum_report_count(spec):
    page_widgets = [item["widget"] for item in spec["pages"][3]["layout"]]
    counters = [w for w in page_widgets if w.get("spec", {}).get("widgetType") == "counter"]
    assert counters
    assert "minimum" in json.dumps(counters).lower()


def test_text_has_no_em_dashes():
    assert "\u2014" not in DASHBOARD_FILE.read_text(encoding="utf-8")


def test_each_page_row_fills_the_twelve_column_grid(spec):
    for page in spec["pages"]:
        rows: dict[int, int] = {}
        for item in page["layout"]:
            position = item["position"]
            rows[position["y"]] = rows.get(position["y"], 0) + position["width"]
        assert all(width == 12 for width in rows.values()), (page["name"], rows)


# ---- the bundle resource ---------------------------------------------------------


def test_the_bundle_resource_points_at_the_file_and_gold():
    resource = yaml.safe_load((ROOT / "resources" / "openfda.dashboard.yml").read_text())
    dashboards = resource["resources"]["dashboards"]
    assert list(dashboards) == ["openfda"]
    definition = dashboards["openfda"]
    assert definition["display_name"] == "${var.schema_prefix}openfda adverse events"
    assert definition["file_path"] == "../src/dashboards/openfda.lvdash.json"
    assert definition["warehouse_id"] == "${var.warehouse_id}"
    assert definition["dataset_catalog"] == "${var.catalog}"
    assert definition["dataset_schema"] == "${var.schema_prefix}gold"


# ---- the helpers the check script uses -------------------------------------------


def test_tables_read_finds_from_and_join_and_subqueries():
    sql = "SELECT a FROM t1 JOIN t2 ON 1=1 WHERE x IN (SELECT x FROM t3)"
    assert dashboard.tables_read(sql) == ["t1", "t2", "t3"]


def test_qualify_puts_catalog_and_gold_schema_in_front_of_each_table():
    names = Names("workspace", "crew_t7_")
    sql = "SELECT a FROM weekly_trends WHERE x IN (SELECT x FROM serious_outcomes_by_drug)"
    assert dashboard.qualify(sql, names) == (
        "SELECT a FROM workspace.crew_t7_gold.weekly_trends "
        "WHERE x IN (SELECT x FROM workspace.crew_t7_gold.serious_outcomes_by_drug)"
    )


def test_check_datasets_passes_when_every_query_returns_a_row(spec):
    seen = []

    def fake_query(sql):
        seen.append(sql)
        return [(5,)]

    failures = dashboard.check_datasets(spec, Names("workspace", "crew_t7_"), fake_query)
    assert failures == []
    assert len(seen) == len(spec["datasets"])
    assert all("workspace.crew_t7_gold." in sql for sql in seen)


def test_check_datasets_names_a_dataset_that_returns_no_rows(spec):
    first = spec["datasets"][0]["name"]

    def fake_query(sql):
        return [(0,)] if f"/* {first} */" in sql else [(3,)]

    failures = dashboard.check_datasets(spec, Names("workspace", "crew_t7_"), fake_query)
    assert len(failures) == 1
    assert first in failures[0]


def test_check_datasets_reports_a_query_that_raises(spec):
    def fake_query(sql):
        raise RuntimeError("boom")

    failures = dashboard.check_datasets(spec, Names("workspace", "crew_t7_"), fake_query)
    assert len(failures) == len(spec["datasets"])
    assert "boom" in failures[0]


# ---- scripts/check_dashboard.py --------------------------------------------------


def load_script():
    import importlib.util

    path = ROOT / "scripts" / "check_dashboard.py"
    module_spec = importlib.util.spec_from_file_location("check_dashboard", path)
    module = importlib.util.module_from_spec(module_spec)
    module_spec.loader.exec_module(module)
    return module


def run_script(run_query, capsys):
    argv = [str(DASHBOARD_FILE), "--catalog", "workspace", "--schema-prefix", "crew_t7_"]
    code = load_script().main(argv, run_query)
    return code, capsys.readouterr().out


def test_script_exits_0_when_every_dataset_has_rows(capsys):
    code, out = run_script(lambda sql: [(4,)], capsys)
    assert code == 0
    assert "ds_weekly" in out


def test_script_exits_1_and_names_the_failing_dataset(capsys):
    code, out = run_script(lambda sql: [(0,)] if "/* ds_weekly */" in sql else [(4,)], capsys)
    assert code == 1
    assert "ds_weekly: returned no rows" in out
