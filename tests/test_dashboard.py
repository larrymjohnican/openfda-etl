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


def bindings(spec, page_index):
    """For each data widget on a page: (widget type, dataset name, fields it selects)."""
    result = []
    for item in spec["pages"][page_index]["layout"]:
        widget = item["widget"]
        for query in widget.get("queries", []):
            fields = {f["name"] for f in query["query"].get("fields", [])}
            result.append((widget["spec"]["widgetType"], query["query"]["datasetName"], fields))
    return result


def test_top_drugs_page_charts_reports_per_drug(spec):
    found = bindings(spec, 0)
    assert ("bar", "ds_top_drugs", {"drug_name", "sum(reports)"}) in found
    assert any(kind == "table" and dataset == "ds_top_drugs" for kind, dataset, _ in found)


def test_reactions_page_has_a_drug_filter_and_a_reaction_table(spec):
    found = bindings(spec, 1)
    assert ("filter-single-select", "ds_drug_reactions", {"drug_name"}) in found
    assert ("table", "ds_drug_reactions", {"reaction", "sum(report_count)"}) in found


def test_weekly_page_charts_reports_and_serious_share_by_labeled_week(spec):
    found = bindings(spec, 2)
    assert ("bar", "ds_weekly", {"week_label", "week_kind", "sum(reports)"}) in found
    assert ("bar", "ds_weekly", {"week_label", "week_kind", "avg(serious_share)"}) in found
    tables = [fields for kind, dataset, fields in found if kind == "table" and dataset == "ds_weekly"]
    assert tables
    assert "is_full_week" in tables[0]


def test_the_weekly_dataset_labels_partial_weeks(spec):
    sql = dict(dashboard.dataset_queries(spec))["ds_weekly"]
    assert "is_full_week" in sql
    assert "partial week" in sql
    assert "(partial, " in sql


def test_serious_outcomes_page_has_rates_and_the_minimum_report_count(spec):
    found = bindings(spec, 3)
    assert ("counter", "ds_serious", {"min(min_reports_shown)"}) in found
    # The bar shows the serious rate alone; the death and hospitalization rates are in the table.
    assert ("bar", "ds_serious", {"drug_name", "avg(serious_rate)"}) in found
    table_rates = {"serious_rate", "death_rate", "hospitalization_rate"}
    assert any(
        kind == "table" and dataset == "ds_serious" and table_rates <= fields for kind, dataset, fields in found
    )


def test_serious_table_shows_the_rates_as_percents(spec):
    widget = next(w for w in charts(spec) if w["name"] == "serious-table")
    columns = {c["fieldName"]: c for c in widget["spec"]["encodings"]["columns"]}
    for name in ("serious_rate", "death_rate", "hospitalization_rate"):
        assert columns[name]["format"]["type"] == "number-percent", name


def test_serious_dataset_runs_by_serious_rate_within_the_top_15(spec):
    # The table follows the chart: highest serious rate first, but only among the 15 drugs
    # with the most reports. Rates differ from the report order, and two drugs tie.
    import sqlite3

    sql = dict(dashboard.dataset_queries(spec))["ds_serious"]
    connection = sqlite3.connect(":memory:")
    connection.execute(
        "CREATE TABLE serious_outcomes_by_drug (drug_name, reports, serious_reports, death_reports, "
        "hospitalization_reports, serious_rate, death_rate, hospitalization_rate)"
    )
    # DRUG0 has 100 reports and the highest rate, but it is not among the 15 most reported.
    # DRUG3 and DRUG7 tie, and DRUG7 is listed first to show the tie runs by name, not by input.
    rates = [0.99, 0.2, 0.5, 0.7, 0.1, 0.3, 0.9, 0.7, 0.4, 0.6, 0.05, 0.8, 0.35, 0.45, 0.25, 0.15]
    rows = [(f"DRUG{i}", 100 + i, rate) for i, rate in enumerate(rates)]
    rows.sort(key=lambda row: row[0] != "DRUG7")
    for name, reports, rate in rows:
        connection.execute(
            "INSERT INTO serious_outcomes_by_drug VALUES (?, ?, 1, 0, 0, ?, 0.0, 0.0)", (name, reports, rate)
        )
    cursor = connection.execute(sql)
    columns = [d[0] for d in cursor.description]
    result = [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]
    names = [row["drug_name"] for row in result]
    assert len(result) == 15
    assert "DRUG0" not in names
    serious = [row["serious_rate"] for row in result]
    assert serious == sorted(serious, reverse=True)
    assert names.index("DRUG3") + 1 == names.index("DRUG7")


def test_every_dataset_feeds_a_widget(spec):
    # The live check runs every dataset, so an unused one would pass for nothing.
    used = {query["query"]["datasetName"] for widget in charts(spec) for query in widget["queries"]}
    assert used == {d["name"] for d in spec["datasets"]}


def test_reactions_dataset_keeps_every_drug_reaction_pair(spec):
    # With no drug picked the table adds up every drug, so the dataset must hold every
    # pair. Trimming each drug to its top reactions first understated the totals, and
    # limiting drugs to those in serious_outcomes_by_drug hid drugs from the picker.
    import sqlite3

    sql = dict(dashboard.dataset_queries(spec))["ds_drug_reactions"]
    connection = sqlite3.connect(":memory:")  # no serious_outcomes_by_drug table here
    connection.execute("CREATE TABLE drug_reaction_counts (drug_name, reaction, report_count)")
    # Drug A: 15 reactions that beat SHARED, which is its 16th with 10 reports.
    pairs = [("A", f"R{i}", 100 + i) for i in range(15)] + [("A", "SHARED", 10)]
    pairs += [("B", "SHARED", 15), ("SMALL", "R0", 1)]
    connection.executemany("INSERT INTO drug_reaction_counts VALUES (?, ?, ?)", pairs)
    rows = connection.execute(sql).fetchall()
    assert len(rows) == len(pairs)
    assert sum(row[2] for row in rows if row[1] == "SHARED") == 25
    assert "SMALL" in {row[0] for row in rows}


def test_the_minimum_report_count_is_taken_over_the_drugs_shown(spec):
    # The counter must show the fewest reports among the rows the page displays. MIN(...)
    # OVER () ran before LIMIT, so it also counted drugs that were cut off.
    import sqlite3

    sql = dict(dashboard.dataset_queries(spec))["ds_serious"]
    connection = sqlite3.connect(":memory:")
    connection.execute(
        "CREATE TABLE serious_outcomes_by_drug (drug_name, reports, serious_reports, death_reports, "
        "hospitalization_reports, serious_rate, death_rate, hospitalization_rate)"
    )
    for index in range(16):  # 16 drugs with 100 to 115 reports: the top 15 start at 101
        connection.execute(
            "INSERT INTO serious_outcomes_by_drug VALUES (?, ?, 1, 0, 0, 0.5, 0.0, 0.0)",
            (f"DRUG{index}", 100 + index),
        )
    cursor = connection.execute(sql)
    columns = [d[0] for d in cursor.description]
    rows = [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]
    assert len(rows) == 15
    assert {row["min_reports_shown"] for row in rows} == {min(row["reports"] for row in rows)} == {101}


def test_text_has_no_em_dashes():
    assert "\u2014" not in DASHBOARD_FILE.read_text(encoding="utf-8")


def test_each_page_row_fills_the_twelve_column_grid(spec):
    for page in spec["pages"]:
        rows: dict[int, int] = {}
        for item in page["layout"]:
            position = item["position"]
            rows[position["y"]] = rows.get(position["y"], 0) + position["width"]
        assert all(width == 12 for width in rows.values()), (page["name"], rows)


# ---- sort order and header size (spec 10, F1) -------------------------------------

SORTS_DATABRICKS_KNOWS = {"alphabetical", "custom-order", "x", "x-reversed", "y", "y-reversed"}


def sorts(node):
    """Every "sort" object anywhere in the JSON, so a new chart cannot hide one."""
    if isinstance(node, dict):
        if "sort" in node:
            yield node["sort"]
        for value in node.values():
            yield from sorts(value)
    elif isinstance(node, list):
        for value in node:
            yield from sorts(value)


def test_top_n_bars_sort_largest_first(spec):
    # The drug is on the y axis and the measure on x, so "x-reversed" runs the drugs from
    # the most reports down. Without a sort the order is whatever the query returned.
    checked = set()
    for widget in charts(spec):
        encodings = widget["spec"]["encodings"]
        if widget["spec"]["widgetType"] != "bar":
            continue
        for axis in ("x", "y"):
            if encodings.get(axis, {}).get("fieldName") == "drug_name":
                checked.add(widget["name"])
                assert encodings[axis]["scale"].get("sort") == {"by": "x-reversed"}, widget["name"]
    assert checked == {"top-drugs-bar", "serious-rates-bar"}


def test_every_sorted_bar_has_one_measure(spec):
    # "x-reversed" sorts by the measure on the other axis. With several measures it does
    # not say which one, so a sorted bar has a single fieldName and no fields list.
    checked = set()
    for widget in charts(spec):
        encodings = widget["spec"]["encodings"]
        if widget["spec"]["widgetType"] != "bar":
            continue
        for axis, other in (("x", "y"), ("y", "x")):
            scale = encodings.get(axis, {}).get("scale", {})
            sort = scale.get("sort")
            if scale.get("type") != "categorical" or not sort:
                continue
            if sort["by"] in ("alphabetical", "custom-order"):
                continue
            checked.add(widget["name"])
            measure = encodings[other]
            assert "fieldName" in measure and "fields" not in measure, widget["name"]
    assert "serious-rates-bar" in checked


def test_every_sort_is_one_databricks_knows(spec):
    found = list(sorts(spec))
    assert found
    assert {s["by"] for s in found} <= SORTS_DATABRICKS_KNOWS


def test_page_headers_are_at_least_three_rows_high(spec):
    for page in spec["pages"]:
        headers = [
            item for item in page["layout"] if item["position"]["y"] == 0 and "multilineTextboxSpec" in item["widget"]
        ]
        assert len(headers) == 1, page["name"]
        assert headers[0]["position"]["height"] >= 3, page["name"]


def test_widgets_on_a_page_do_not_overlap(spec):
    for page in spec["pages"]:
        boxes = [(item["widget"]["name"], item["position"]) for item in page["layout"]]
        for index, (name, a) in enumerate(boxes):
            for other, b in boxes[index + 1 :]:
                apart = (
                    a["x"] + a["width"] <= b["x"]
                    or b["x"] + b["width"] <= a["x"]
                    or a["y"] + a["height"] <= b["y"]
                    or b["y"] + b["height"] <= a["y"]
                )
                assert apart, f"{page['name']}: {name} overlaps {other}"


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


QUOTED_JOIN = "SELECT a FROM weekly_trends JOIN `other`.`silver`.`events` ON 1 = 1"


@pytest.mark.parametrize(
    "sql",
    [
        QUOTED_JOIN,
        'SELECT a FROM "weekly_trends"',
        "SELECT a FROM weekly_trends, serious_outcomes_by_drug",
    ],
)
def test_table_references_the_matcher_cannot_read_are_refused(sql):
    # Skipping them silently would let a query read outside gold and pass the other tests.
    with pytest.raises(ValueError, match="unsupported table reference"):
        dashboard.tables_read(sql)
    with pytest.raises(ValueError, match="unsupported table reference"):
        dashboard.qualify(sql, Names("workspace", "crew_t7_"))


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
