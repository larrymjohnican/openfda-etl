"""Names builds every catalog, schema, table and volume path in one place."""
import pytest

from lakehouse.config import PROD, Names


def test_schema_joins_prefix_and_layer():
    assert Names("workspace", "crew_t1_").schema("bronze") == "workspace.crew_t1_bronze"


def test_table_is_schema_plus_table_name():
    names = Names("workspace", "crew_t1_")
    assert names.table("silver", "adverse_events") == "workspace.crew_t1_silver.adverse_events"


def test_volume_paths_live_in_the_bronze_schema():
    names = Names("workspace", "crew_t1_")
    assert names.landing_dir == "/Volumes/workspace/crew_t1_bronze/landing"
    assert names.incoming_dir == "/Volumes/workspace/crew_t1_bronze/landing/incoming"
    assert names.checkpoints_dir == "/Volumes/workspace/crew_t1_bronze/checkpoints"


def test_empty_prefix_is_allowed():
    assert Names("openfda", "").schema("gold") == "openfda.gold"


@pytest.mark.parametrize(
    ("catalog", "prefix"),
    [("Work space", ""), ("workspace", "bad-prefix"), ("1abc", ""), ("", "")],
)
def test_bad_names_are_rejected(catalog, prefix):
    with pytest.raises(ValueError):
        Names(catalog, prefix)


def test_prod_uses_workspace_catalog_because_create_catalog_is_refused():
    # The Task 1 probe: CREATE CATALOG is refused on Free Edition (no storage root),
    # so prod lives in the workspace catalog behind an openfda_ prefix.
    assert PROD == Names("workspace", "openfda_")
    assert PROD.schema("bronze") == "workspace.openfda_bronze"
