"""setup_statements turns lakehouse/sql/*.sql into single, filled-in statements."""
from lakehouse.config import Names
from lakehouse.setup import run_setup, setup_statements

NAMES = Names("workspace", "crew_t1_")


def test_no_placeholders_are_left():
    for statement in setup_statements(NAMES):
        assert "{" not in statement
        assert "}" not in statement


def test_statements_name_the_prefixs_schemas():
    text = "\n".join(setup_statements(NAMES))
    for layer in ("bronze", "silver", "gold"):
        assert f"workspace.crew_t1_{layer}" in text


def test_volumes_are_created_in_bronze_if_not_exists():
    statements = setup_statements(NAMES)
    for volume in ("landing", "checkpoints"):
        assert any(
            "CREATE VOLUME IF NOT EXISTS" in s and f"workspace.crew_t1_bronze.{volume}" in s
            for s in statements
        )


def test_every_statement_is_idempotent():
    for statement in setup_statements(NAMES):
        assert "IF NOT EXISTS" in statement


def test_run_setup_runs_each_statement_in_order():
    ran = []

    class FakeSpark:
        def sql(self, statement):
            ran.append(statement)

    run_setup(FakeSpark(), NAMES)
    assert ran == setup_statements(NAMES)
