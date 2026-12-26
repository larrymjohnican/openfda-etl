"""gold_write: which tables get built, and how a failed quality check is reported."""
import pytest
from gold_frames import Q3_END, Q3_START, make_drugs, make_events, make_reactions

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


def test_raise_if_failed_does_nothing_when_every_check_passed():
    raise_if_failed([])


def test_raise_if_failed_lists_every_message():
    messages = ["weekly_trends: 1 row(s) with NULL week_start", "drug_reaction_counts: is empty"]
    with pytest.raises(RuntimeError) as error:
        raise_if_failed(messages)
    for message in messages:
        assert message in str(error.value)
