"""gold_write: which tables get built, and how a failed quality check is reported."""
import pytest
from gold_frames import Q3_END, Q3_START, make_drugs, make_events, make_reactions

from lakehouse import gold_write
from lakehouse.config import Names
from lakehouse.gold_write import build_gold, raise_if_failed


def test_build_gold_returns_the_three_gold_tables(spark):
    events = make_events(spark, [("r1", Q3_START, "1", None, None)])
    drugs = make_drugs(spark, [("r1", 0, "ASPIRIN", None, "1")])
    reactions = make_reactions(spark, [("r1", 0, "NAUSEA")])

    gold = build_gold(events, drugs, reactions, Q3_START, Q3_END, 1)

    assert set(gold) == {"drug_reaction_counts", "serious_outcomes_by_drug", "weekly_trends"}
    assert gold["drug_reaction_counts"].collect()[0].report_count == 1
    assert gold["serious_outcomes_by_drug"].collect()[0].reports == 1
    assert sum(row.reports for row in gold["weekly_trends"].collect()) == 1


def test_build_gold_passes_min_reports_to_the_serious_outcomes_table(spark):
    events = make_events(spark, [("r1", Q3_START, "1", None, None)])
    drugs = make_drugs(spark, [("r1", 0, "ASPIRIN", None, "1")])
    reactions = make_reactions(spark, [("r1", 0, "NAUSEA")])

    gold = build_gold(events, drugs, reactions, Q3_START, Q3_END, 2)

    assert gold["serious_outcomes_by_drug"].count() == 0


class FakeTableReader:
    """Just enough of a SparkSession: table(name) returns a marker naming the table."""

    def __init__(self):
        self.read = []

    def table(self, name):
        self.read.append(name)
        return f"frame:{name}"


def test_run_quality_checks_the_saved_gold_tables_and_raises_with_every_message(monkeypatch):
    spark = FakeTableReader()
    seen = {}

    def fake_check_gold(events, drugs, reactions, saved, start, end, min_reports):
        seen.update(events=events, saved=saved, window=(start, end), min_reports=min_reports)
        return ["weekly_trends: first problem", "drug_reaction_counts: second problem"]

    monkeypatch.setattr(gold_write.quality, "check_gold", fake_check_gold)

    with pytest.raises(RuntimeError) as error:
        gold_write.run_quality(spark, Names("workspace", "crew_t6_"), Q3_START, Q3_END, 5)

    assert "first problem" in str(error.value)
    assert "second problem" in str(error.value)
    # The checks run on the tables as saved, not on frames built in memory.
    assert seen["saved"] == {
        "drug_reaction_counts": "frame:workspace.crew_t6_gold.drug_reaction_counts",
        "serious_outcomes_by_drug": "frame:workspace.crew_t6_gold.serious_outcomes_by_drug",
        "weekly_trends": "frame:workspace.crew_t6_gold.weekly_trends",
    }
    assert seen["events"] == "frame:workspace.crew_t6_silver.adverse_events"
    assert seen["window"] == (Q3_START, Q3_END)
    assert seen["min_reports"] == 5


def test_run_quality_returns_when_every_check_passes(monkeypatch):
    monkeypatch.setattr(gold_write.quality, "check_gold", lambda *args: [])
    gold_write.run_quality(FakeTableReader(), Names("workspace", "crew_t6_"), Q3_START, Q3_END, 5)


def test_raise_if_failed_does_nothing_when_every_check_passed():
    raise_if_failed([])


def test_raise_if_failed_lists_every_message():
    messages = ["weekly_trends: 1 row(s) with NULL week_start", "drug_reaction_counts: is empty"]
    with pytest.raises(RuntimeError) as error:
        raise_if_failed(messages)
    for message in messages:
        assert message in str(error.value)
